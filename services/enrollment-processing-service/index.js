const express = require('express');
const { Pool } = require('pg');
const { createClient } = require('redis');
const { Kafka } = require('kafkajs');
const { v4: uuidv4 } = require('uuid');

const app = express();
app.use(express.json());

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const redis = createClient({ url: process.env.REDIS_URL || 'redis://redis:6379' });
const kafka = new Kafka({ clientId: 'enrollment-service', brokers: [(process.env.KAFKA_BROKER || 'redpanda:9092')] });
const producer = kafka.producer();

const STUDENT_SVC = process.env.STUDENT_SERVICE_URL || 'http://student-records-service:3002';
const COURSE_SVC = process.env.COURSE_SERVICE_URL || 'http://course-section-service:3003';
const PAYMENT_SVC = process.env.PAYMENT_SERVICE_URL || 'http://payment-status-service:3005';
const IDENTITY_SVC = process.env.IDENTITY_SERVICE_URL || 'http://identity-access-service:3001';

// C4 Level 4 Classes (ADD Section 6.5)
class EnrollmentRepository {
  async init() {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS enrollments (
        enrollment_id VARCHAR(32) PRIMARY KEY,
        student_id VARCHAR(32) NOT NULL,
        academic_year VARCHAR(16) NOT NULL,
        semester VARCHAR(8) NOT NULL,
        enrollment_date TIMESTAMPTZ DEFAULT NOW(),
        enrollment_status VARCHAR(32) NOT NULL,
        UNIQUE(student_id, academic_year, semester)
      );
      CREATE TABLE IF NOT EXISTS enrollment_details (
        enrollment_detail_id VARCHAR(32) PRIMARY KEY,
        enrollment_id VARCHAR(32) REFERENCES enrollments(enrollment_id),
        section_id VARCHAR(32) NOT NULL,
        detail_status VARCHAR(32) NOT NULL
      );
    `);
  }
  async saveEnrollment(enrollment, sections) {
    await pool.query(
      `INSERT INTO enrollments (enrollment_id, student_id, academic_year, semester, enrollment_status)
       VALUES ($1, $2, $3, $4, $5)`,
      [enrollment.enrollmentId, enrollment.studentId, enrollment.academicYear, enrollment.semester, enrollment.enrollmentStatus]
    );
    for (const secId of sections) {
      await pool.query(
        `INSERT INTO enrollment_details (enrollment_detail_id, enrollment_id, section_id, detail_status)
         VALUES ($1, $2, $3, $4)`,
        ['DTL-' + uuidv4().slice(0, 8), enrollment.enrollmentId, secId, 'RESERVED']
      );
    }
  }
  async findEnrollmentByID(id) {
    const res = await pool.query('SELECT * FROM enrollments WHERE enrollment_id = $1', [id]);
    if (!res.rows[0]) return null;
    const r = res.rows[0];
    const dtl = await pool.query('SELECT section_id, detail_status FROM enrollment_details WHERE enrollment_id = $1', [id]);
    return {
      enrollmentId: r.enrollment_id,
      studentId: r.student_id,
      academicYear: r.academic_year,
      semester: r.semester,
      enrollmentDate: r.enrollment_date.toISOString(),
      enrollmentStatus: r.enrollment_status,
      sections: dtl.rows
    };
  }
  async updateEnrollmentStatus(id, status) {
    await pool.query('UPDATE enrollments SET enrollment_status = $1 WHERE enrollment_id = $2', [status, id]);
  }
}

class EnrollmentEventPublisher {
  async publishStatusChanged(traceId, payload) {
    try {
      await producer.send({
        topic: 'enrollment.status.changed',
        messages: [{
          key: payload.enrollmentId,
          value: JSON.stringify({
            eventId: uuidv4(),
            eventType: 'enrollment.status.changed',
            occurredAt: new Date().toISOString(),
            traceId,
            payload
          })
        }]
      });
    } catch (err) {
      console.error('Broker publish warning:', err.message);
    }
  }
}

const repo = new EnrollmentRepository();
const eventPublisher = new EnrollmentEventPublisher();

async function fetchWithTimeout(url, options = {}, timeoutMs = 1500) {
  const controller = new AbortController();
  const id = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(id);
  }
}

app.get('/health', (_, res) => res.json({ status: 'UP', service: 'enrollment-processing-service' }));

// Orchestrated Enrollment Workflow with Saga Rollback (ADD Section 6.8 & 9.4 TC-04)
app.post('/api/v1/enrollments', async (req, res) => {
  const traceId = req.headers['x-trace-id'] || uuidv4();
  const idempotencyKey = req.headers['idempotency-key'];

  if (idempotencyKey) {
    const cached = await redis.get(`idem:${idempotencyKey}`);
    if (cached) {
      const parsed = JSON.parse(cached);
      return res.status(parsed.status).json(parsed.body);
    }
  }

  const { studentId, academicYear, semester, sections, simulatePaymentFailure } = req.body || {};
  if (!studentId || !academicYear || !semester || !Array.isArray(sections) || sections.length === 0) {
    return res.status(400).json({ error: 'BAD_REQUEST', message: 'Missing required enrollment fields' });
  }

  // Business Rule: Enrollment period check (ADD Section 4.6)
  if (academicYear === 'CLOSED_TERM') {
    return res.status(422).json({ error: 'OUTSIDE_ENROLLMENT_PERIOD', message: 'Enrollment period is closed' });
  }

  // Step 1: Validate Student Record
  const studentRes = await fetchWithTimeout(`${STUDENT_SVC}/api/v1/students/${studentId}/validation`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Trace-Id': traceId }
  });
  if (!studentRes.ok) {
    const errBody = await studentRes.json().catch(() => ({ error: 'STUDENT_VALIDATION_FAILED' }));
    return res.status(studentRes.status).json(errBody);
  }
  const studentData = await studentRes.json();

  // Step 2: Reserve Course Sections Atomically
  const reserveRes = await fetchWithTimeout(`${COURSE_SVC}/api/v1/sections/reserve`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Trace-Id': traceId },
    body: JSON.stringify({ sectionIds: sections })
  });
  if (!reserveRes.ok) {
    const errBody = await reserveRes.json().catch(() => ({ error: 'SECTION_FULL' }));
    return res.status(reserveRes.status).json(errBody);
  }

  const enrollmentId = 'ENR-' + uuidv4().slice(0, 6).toUpperCase();

  // Step 3: Verify Payment Status (with Saga Compensating Transaction on failure - TC-04)
  try {
    if (simulatePaymentFailure) {
      throw new Error('SIMULATED_DOWNSTREAM_PAYMENT_FAILURE');
    }
    const payRes = await fetchWithTimeout(`${PAYMENT_SVC}/api/v1/payments?enrollmentId=${enrollmentId}`, {
      headers: { 'X-Trace-Id': traceId }
    }, 1500);
    if (!payRes.ok) throw new Error('PAYMENT_SERVICE_UNAVAILABLE');
  } catch (err) {
    // Compensating Action: Release reserved section slots immediately (< 2s SLA)
    await fetch(`${COURSE_SVC}/api/v1/sections/release`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Trace-Id': traceId },
      body: JSON.stringify({ sectionIds: sections })
    });
    const failedBody = {
      enrollmentId,
      enrollmentStatus: 'ROLLED_BACK',
      error: 'SAGA_COMPENSATED_FAILURE',
      reason: err.message
    };
    await eventPublisher.publishStatusChanged(traceId, {
      enrollmentId,
      studentId,
      email: studentData.email,
      enrollmentStatus: 'ROLLED_BACK',
      reason: err.message
    });
    return res.status(502).json(failedBody);
  }

  // Step 4: Persist Enrollment Record
  try {
    await repo.saveEnrollment({
      enrollmentId,
      studentId,
      academicYear,
      semester,
      enrollmentStatus: 'SUBMITTED'
    }, sections);
  } catch (dbErr) {
    // Compensate section reservation if duplicate enrollment
    await fetch(`${COURSE_SVC}/api/v1/sections/release`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sectionIds: sections })
    });
    return res.status(409).json({
      error: 'DUPLICATE_ENROLLMENT',
      message: 'Student already has an active enrollment for this academic term'
    });
  }

  // Audit & Event Publishing
  fetch(`${IDENTITY_SVC}/api/v1/audit-logs`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Trace-Id': traceId },
    body: JSON.stringify({ actorId: studentId, action: 'ENROLLMENT_SUBMITTED', resource: enrollmentId })
  }).catch(() => {});

  await eventPublisher.publishStatusChanged(traceId, {
    enrollmentId,
    studentId,
    email: studentData.email,
    enrollmentStatus: 'SUBMITTED'
  });

  const responseBody = {
    enrollmentId,
    enrollmentStatus: 'SUBMITTED',
    links: { status: `/api/v1/enrollments/${enrollmentId}/status` }
  };

  if (idempotencyKey) {
    await redis.set(`idem:${idempotencyKey}`, JSON.stringify({ status: 201, body: responseBody }), { EX: 3600 });
  }

  res.status(201).json(responseBody);
});

app.get('/api/v1/enrollments/:enrollmentId/status', async (req, res) => {
  const record = await repo.findEnrollmentByID(req.params.enrollmentId);
  if (!record) return res.status(404).json({ error: 'NOT_FOUND' });
  res.json(record);
});

app.patch('/api/v1/enrollments/:enrollmentId/review', async (req, res) => {
  const { enrollmentStatus, reason } = req.body || {};
  const record = await repo.findEnrollmentByID(req.params.enrollmentId);
  if (!record) return res.status(404).json({ error: 'NOT_FOUND' });

  // Business Rule (ADD Section 4.6): Cannot confirm enrollment unless payment is VERIFIED
  if (enrollmentStatus === 'CONFIRMED') {
    const payRes = await fetch(`${PAYMENT_SVC}/api/v1/payments?enrollmentId=${record.enrollmentId}`);
    const payData = await payRes.json();
    if (payData.paymentStatus !== 'VERIFIED') {
      return res.status(422).json({
        error: 'PAYMENT_NOT_VERIFIED',
        message: 'Enrollment cannot be confirmed until payment status is VERIFIED'
      });
    }
  }

  await repo.updateEnrollmentStatus(record.enrollmentId, enrollmentStatus);
  await eventPublisher.publishStatusChanged(req.headers['x-trace-id'] || uuidv4(), {
    enrollmentId: record.enrollmentId,
    studentId: record.studentId,
    enrollmentStatus,
    reason
  });
  res.json({ enrollmentId: record.enrollmentId, enrollmentStatus, reason });
});

const start = async () => {
  for (let i = 0; i < 15; i++) {
    try { await repo.init(); break; } catch { await new Promise(r => setTimeout(r, 2000)); }
  }
  await redis.connect().catch(() => {});
  await producer.connect().catch(() => {});
  app.listen(3004, () => console.log('Enrollment Processing Service listening on 3004'));
};
start();

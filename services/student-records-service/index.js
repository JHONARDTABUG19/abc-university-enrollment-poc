const express = require('express');
const { Pool } = require('pg');

const app = express();
app.use(express.json());
const pool = new Pool({ connectionString: process.env.DATABASE_URL });

class StudentRecordRepository {
  async init() {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS students (
        student_id VARCHAR(32) PRIMARY KEY,
        student_no VARCHAR(32) UNIQUE NOT NULL,
        first_name VARCHAR(64) NOT NULL,
        last_name VARCHAR(64) NOT NULL,
        email VARCHAR(128) NOT NULL,
        program VARCHAR(64) NOT NULL,
        year_level INT NOT NULL,
        status VARCHAR(32) NOT NULL
      );
    `);
    await pool.query(`
      INSERT INTO students (student_id, student_no, first_name, last_name, email, program, year_level, status)
      VALUES
        ('STU-0001', '2024-00001-QC-0', 'Juan', 'Dela Cruz', 'juan.delacruz@abc.edu.ph', 'BSIT', 3, 'ACTIVE'),
        ('STU-0002', '2024-00002-QC-0', 'Maria', 'Santos', 'maria.santos@abc.edu.ph', 'BSIT', 3, 'INCOMPLETE_DOCS')
      ON CONFLICT (student_id) DO NOTHING;
    `);
  }
  async findById(studentId) {
    const res = await pool.query('SELECT * FROM students WHERE student_id = $1', [studentId]);
    if (!res.rows[0]) return null;
    const r = res.rows[0];
    // Canonical Data Model (CDM) mapping (ADD Section 8.2)
    return {
      studentId: r.student_id,
      studentNo: r.student_no,
      firstName: r.first_name,
      lastName: r.last_name,
      email: r.email,
      program: r.program,
      yearLevel: r.year_level,
      status: r.status
    };
  }
}

const repo = new StudentRecordRepository();

app.get('/health', (_, res) => res.json({ status: 'UP', service: 'student-records-service' }));

app.post('/api/v1/students/:studentId/validation', async (req, res) => {
  const student = await repo.findById(req.params.studentId);
  if (!student) {
    return res.status(404).json({ error: 'NOT_FOUND', message: 'Student record not found' });
  }
  if (student.status === 'INCOMPLETE_DOCS') {
    return res.status(422).json({
      error: 'REQUIRED_DOCUMENT_MISSING',
      valid: false,
      studentId: student.studentId,
      message: 'Required enrollment documents are incomplete'
    });
  }
  res.json({
    studentId: student.studentId,
    valid: student.status === 'ACTIVE',
    program: student.program,
    email: student.email
  });
});

app.get('/api/v1/students/:studentId', async (req, res) => {
  const student = await repo.findById(req.params.studentId);
  if (!student) return res.status(404).json({ error: 'NOT_FOUND' });
  res.json(student);
});

app.patch('/api/v1/students/:studentId', async (req, res) => {
  const { status, yearLevel } = req.body || {};
  await pool.query(
    'UPDATE students SET status = COALESCE($1, status), year_level = COALESCE($2, year_level) WHERE student_id = $3',
    [status, yearLevel, req.params.studentId]
  );
  res.json(await repo.findById(req.params.studentId));
});

const start = async () => {
  for (let i = 0; i < 15; i++) {
    try { await repo.init(); break; } catch { await new Promise(r => setTimeout(r, 2000)); }
  }
  app.listen(3002, () => console.log('Student Records Service listening on 3002'));
};
start();

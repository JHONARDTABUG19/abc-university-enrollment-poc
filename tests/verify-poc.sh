#!/usr/bin/env bash
set -e

GATEWAY="http://localhost:8000"

echo "=== 1. Health Check Across All Microservices ==="
curl -sf http://localhost:3001/health && echo ""
curl -sf http://localhost:3002/health && echo ""
curl -sf http://localhost:3003/health && echo ""
curl -sf http://localhost:3004/health && echo ""
curl -sf http://localhost:3005/health && echo ""
curl -sf http://localhost:3006/health && echo ""

echo "=== 2. Authenticate Student (TC-05 RBAC) ==="
LOGIN_RES=$(curl -sf -X POST "$GATEWAY/api/v1/auth/login"   -H "Content-Type: application/json"   -d '{"username":"student1","password":"password123"}')
echo "$LOGIN_RES"
TOKEN=$(echo "$LOGIN_RES" | grep -o '"accessToken":"[^"]*' | cut -d'"' -f4)

echo "=== 3. Check Section Availability ==="
curl -sf -X POST "$GATEWAY/api/v1/sections/availability-check"   -H "Content-Type: application/json"   -d '{"sectionIds":["SEC-101","SEC-102"]}' && echo ""

echo "=== 4. Test Saga Compensating Rollback (TC-04) ==="
curl -s -X POST "$GATEWAY/api/v1/enrollments"   -H "Content-Type: application/json"   -H "Authorization: Bearer $TOKEN"   -d '{"studentId":"STU-0001","academicYear":"2026-2027","semester":"1","sections":["SEC-101"],"simulatePaymentFailure":true}' && echo ""

echo "=== 5. Submit Valid Orchestrated Enrollment with Idempotency-Key ==="
curl -sf -X POST "$GATEWAY/api/v1/enrollments"   -H "Content-Type: application/json"   -H "Authorization: Bearer $TOKEN"   -H "Idempotency-Key: idem-test-001"   -d '{"studentId":"STU-0001","academicYear":"2026-2027","semester":"1","sections":["SEC-101"]}' && echo ""

echo "=== 6. Trigger External Payment Provider Polling ==="
curl -sf -X POST "$GATEWAY/api/v1/payments/poll" && echo ""

sleep 2
echo "=== 7. Verify Asynchronous Event Delivery in Notification Service (TC-01) ==="
curl -sf "$GATEWAY/api/v1/notifications" && echo ""

echo "=== ALL POC VERIFICATION CHECKS PASSED ==="

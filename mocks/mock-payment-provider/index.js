const express = require('express');
const app = express();
app.use(express.json());

app.get('/health', (_, res) => res.json({ status: 'UP', service: 'mock-payment-provider' }));
app.get('/payments', (req, res) => {
  res.json({
    payments: [
      {
        paymentId: 'PAY-0003',
        enrollmentId: 'ENR-DEMO03',
        referenceNumber: 'REF-0003',
        amount: 12500.00,
        paymentDate: '2026-11-28',
        paymentStatus: 'VERIFIED'
      }
    ]
  });
});

app.listen(4001, () => console.log('Mock Payment Provider listening on 4001'));

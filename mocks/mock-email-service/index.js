const express = require('express');
const app = express();
app.use(express.json());

const sentLogs = [];
app.get('/health', (_, res) => res.json({ status: 'UP', service: 'mock-email-service' }));
app.post('/send', (req, res) => {
  const entry = { messageId: 'MSG-' + Date.now(), ...req.body, sentAt: new Date().toISOString() };
  sentLogs.push(entry);
  console.log('Email dispatched:', entry);
  res.status(202).json(entry);
});
app.get('/sent', (_, res) => res.json({ sentLogs }));

app.listen(4002, () => console.log('Mock Email Service listening on 4002'));

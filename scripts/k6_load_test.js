import http from 'k6/http';
import crypto from 'k6/crypto';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'https://tomato.161.118.188.165.sslip.io';
const WEBHOOK_SECRET = __ENV.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const P95_THRESHOLD_MS = Number(__ENV.P95_THRESHOLD_MS || 1500);

export const options = {
  scenarios: {
    location_pings: {
      executor: 'constant-vus',
      vus: 50,
      duration: '30s',
      exec: 'locationPings',
    },
    order_lifecycle: {
      executor: 'constant-vus',
      vus: 15,
      duration: '30s',
      exec: 'orderLifecycle',
    },
    surge_and_health: {
      executor: 'constant-vus',
      vus: 10,
      duration: '30s',
      exec: 'surgeAndHealth',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: [`p(95)<${P95_THRESHOLD_MS}`],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/eval/actors`,
    JSON.stringify({
      riders: 50,
      restaurants: 10,
      customers: 20,
      near: { lat: 12.9716, lng: 77.5946 },
      rider_capacity: 2,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(res, { 'setup actors 200': (r) => r.status === 200 });
  return res.json();
}

export function locationPings(data) {
  const rider = data.riders[(__VU - 1) % data.riders.length];
  const lat = 12.9716 + (Math.random() - 0.5) * 0.02;
  const lng = 77.5946 + (Math.random() - 0.5) * 0.02;
  const res = http.post(
    `${BASE_URL}/api/riders/${rider.id}/location`,
    JSON.stringify({ lat, lng, speed_kmh: 24.0 }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${rider.token}`,
      },
    }
  );
  check(res, { 'location ping 200': (r) => r.status === 200 });
  sleep(0.25);
}

export function orderLifecycle(data) {
  const cust = data.customers[(__VU - 1) % data.customers.length];
  const rest = data.restaurants[(__VU + __ITER) % data.restaurants.length];

  // 1. Create order (idempotent)
  const createRes = http.post(
    `${BASE_URL}/api/orders`,
    JSON.stringify({
      restaurant_id: rest.id,
      items: [{ name: 'Load Test Meal', quantity: 1, price: 250.0 }],
      total: 250.0,
      dropoff_lat: 12.981,
      dropoff_lng: 77.605,
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${cust.token}`,
        'Idempotency-Key': `k6-${__VU}-${__ITER}-${Date.now()}`,
      },
    }
  );
  if (!check(createRes, { 'order create 201': (r) => r.status === 201 })) {
    sleep(0.3);
    return;
  }
  const orderId = createRes.json('id');

  // 2. Signed payment webhook
  const ts = Math.floor(Date.now() / 1000);
  const whBody = JSON.stringify({
    id: `k6_evt_${__VU}_${__ITER}_${Date.now()}`,
    type: 'payment.succeeded',
    data: { order_id: orderId, amount: 250.0 },
  });
  const sig = crypto.hmac('sha256', WEBHOOK_SECRET, `${ts}.${whBody}`, 'hex');
  const whRes = http.post(`${BASE_URL}/api/payments/webhook`, whBody, {
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': `t=${ts},v1=${sig}`,
    },
  });
  check(whRes, {
    'webhook 200 accepted': (r) => r.status === 200 && r.json('order_status') === 'ACCEPTED',
  });

  // 3. Mark READY (enqueues async dispatch job)
  const readyRes = http.post(
    `${BASE_URL}/api/orders/${orderId}/status`,
    JSON.stringify({ status: 'READY' }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${rest.token}`,
      },
    }
  );
  check(readyRes, { 'order ready 200': (r) => r.status === 200 });

  // 4. Read order back
  const getRes = http.get(`${BASE_URL}/api/orders/${orderId}`, {
    headers: { Authorization: `Bearer ${cust.token}` },
  });
  check(getRes, { 'order get 200': (r) => r.status === 200 });

  // 5. Clean up synthetic READY order so load tests leave zero backlog
  const cancelRes = http.post(
    `${BASE_URL}/api/orders/${orderId}/status`,
    JSON.stringify({ status: 'CANCELLED', reason: 'k6 load test cleanup' }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${rest.token}`,
      },
    }
  );
  check(cancelRes, { 'order cleanup cancel 200': (r) => r.status === 200 });

  sleep(0.3);
}

export function surgeAndHealth() {
  const sRes = http.get(`${BASE_URL}/api/dispatch/surge?lat=12.9716&lng=77.5946`);
  check(sRes, { 'surge 200': (r) => r.status === 200 });

  const hRes = http.get(`${BASE_URL}/api/health/ready`);
  check(hRes, { 'health ready 200': (r) => r.status === 200 });

  sleep(0.3);
}

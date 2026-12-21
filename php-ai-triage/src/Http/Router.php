<?php

declare(strict_types=1);

namespace App\Http;

use App\Database\TicketRepository;
use App\Queue\TriageWorker;

/**
 * Lightweight PSR-4 HTTP router for the AI triage webhook API and dashboard UI.
 */
final class Router
{
    public function __construct(
        private readonly TicketRepository $repo,
        private readonly TriageWorker $worker,
    ) {
    }

    /**
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    public function dispatch(string $method, string $path, string $rawBody = ''): array
    {
        $cleanPath = parse_url($path, PHP_URL_PATH) ?: '/';

        if ($method === 'GET' && $cleanPath === '/') {
            return [
                'status' => 200,
                'headers' => ['Content-Type' => 'text/html; charset=utf-8'],
                'body' => self::dashboardHtml(),
            ];
        }

        if ($method === 'GET' && $cleanPath === '/healthz') {
            return $this->json(200, ['status' => 'ok', 'service' => 'php-ai-triage']);
        }

        if ($method === 'GET' && $cleanPath === '/api/metrics') {
            return $this->json(200, $this->repo->metrics());
        }

        if ($method === 'GET' && $cleanPath === '/api/tickets') {
            return $this->json(200, ['tickets' => $this->repo->listRecent(25)]);
        }

        if ($method === 'POST' && $cleanPath === '/api/webhooks/triage') {
            $data = json_decode($rawBody, true);
            if (!is_array($data)) {
                return $this->json(400, ['error' => 'Invalid JSON payload']);
            }

            $channel = trim((string) ($data['channel'] ?? 'web'));
            $sender = trim((string) ($data['sender'] ?? ''));
            $subject = trim((string) ($data['subject'] ?? ''));
            $body = trim((string) ($data['body'] ?? ''));
            $idem = isset($data['idempotency_key']) ? trim((string) $data['idempotency_key']) : null;

            if ($sender === '' || $subject === '' || $body === '') {
                return $this->json(422, ['error' => 'sender, subject, and body are required']);
            }

            $res = $this->repo->enqueue($channel, $sender, $subject, $body, $idem);

            // Optionally drain synchronously when ?sync=1 is passed (handy for instant UI demos).
            if (str_contains($path, 'process=1')) {
                $this->worker->runBatch(10);
                $updated = $this->repo->findById($res['id']);
                return $this->json($res['duplicate'] ? 200 : 201, [
                    'ticket' => $updated,
                    'duplicate' => $res['duplicate'],
                ]);
            }

            return $this->json($res['duplicate'] ? 200 : 202, $res);
        }

        if ($method === 'POST' && $cleanPath === '/api/worker/run') {
            $summary = $this->worker->runBatch(20);
            return $this->json(200, $summary);
        }

        return $this->json(404, ['error' => 'Not found']);
    }

    /**
     * @param array<string, mixed> $payload
     * @return array{status: int, headers: array<string, string>, body: string}
     */
    private function json(int $status, array $payload): array
    {
        return [
            'status' => $status,
            'headers' => ['Content-Type' => 'application/json; charset=utf-8'],
            'body' => json_encode($payload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES),
        ];
    }

    private static function dashboardHtml(): string
    {
        return <<<'HTML'
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>PHP 8.4 AI Lead & Support Triage Pipeline</title>
  <style>
    :root { --bg:#0f172a; --card:#1e293b; --border:#334155; --text:#f1f5f9; --muted:#94a3b8; --brand:#38bdf8; --ok:#22c55e; --warn:#f59e0b; --bad:#ef4444; }
    * { box-sizing:border-box; }
    body { margin:0; font-family: ui-sans-serif, system-ui, sans-serif; background:var(--bg); color:var(--text); padding:24px; }
    .wrap { max-width:1150px; margin:0 auto; }
    h1 { margin:0 0 6px 0; font-size:22px; }
    .sub { color:var(--muted); font-size:13px; margin-bottom:20px; }
    .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(160px, 1fr)); gap:12px; margin-bottom:20px; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:14px 16px; }
    .label { color:var(--muted); font-size:11px; text-transform:uppercase; letter-spacing:0.06em; }
    .val { font-size:24px; font-weight:700; margin-top:4px; }
    .panel { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:16px; margin-bottom:20px; }
    .row { display:flex; flex-wrap:wrap; gap:10px; margin-top:10px; }
    input, select, textarea { background:#0f172a; color:var(--text); border:1px solid var(--border); border-radius:8px; padding:8px 10px; font-size:13px; }
    button { background:#334155; color:var(--text); border:1px solid var(--border); border-radius:8px; padding:8px 14px; font-weight:600; font-size:13px; cursor:pointer; }
    button.primary { background:var(--brand); color:#0f172a; border-color:var(--brand); }
    table { width:100%; border-collapse:collapse; background:var(--card); border:1px solid var(--border); border-radius:12px; overflow:hidden; }
    th, td { text-align:left; padding:10px 12px; border-bottom:1px solid var(--border); font-size:13px; vertical-align:top; }
    th { background:#172033; color:var(--muted); }
    .pill { display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; font-weight:700; text-transform:uppercase; }
    .completed { background:#052e16; color:#86efac; }
    .queued, .processing { background:#172554; color:#93c5fd; }
    .retrying { background:#451a03; color:#fcd34d; }
    .dead_letter { background:#450a0a; color:#fca5a5; }
    .critical { color:#f87171; font-weight:700; }
    .high { color:#fbbf24; font-weight:700; }
  </style>
</head>
<body>
<div class="wrap">
  <h1>AI Lead & Support Triage Pipeline <span style="font-size:12px;color:var(--brand);">PHP 8.4 + SQLite WAL + Structured JSON Agent</span></h1>
  <div class="sub">Idempotent webhook ingest → async queue worker → strict schema validation → Slack/Linear routing + DLQ retries</div>

  <div class="grid">
    <div class="card"><div class="label">Total Tickets</div><div class="val" id="m-total">0</div></div>
    <div class="card"><div class="label">Completed</div><div class="val" style="color:var(--ok)" id="m-ok">0</div></div>
    <div class="card"><div class="label">Queued / Retrying</div><div class="val" style="color:var(--warn)" id="m-wait">0</div></div>
    <div class="card"><div class="label">Dead Letter</div><div class="val" style="color:var(--bad)" id="m-dlq">0</div></div>
    <div class="card"><div class="label">Avg Triage Latency</div><div class="val" id="m-lat">0 ms</div></div>
  </div>

  <div class="panel">
    <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;">
      <strong>Test Webhook Ingest & Queue Worker</strong>
      <div style="display:flex;gap:8px;flex-wrap:wrap;">
        <button onclick="preset('lead')">Preset: Enterprise Lead</button>
        <button onclick="preset('billing')">Preset: Double Charge</button>
        <button onclick="preset('outage')">Preset: Prod 500 Outage</button>
        <button onclick="preset('fail')">Preset: Simulate AI Failure</button>
        <button class="primary" onclick="runWorker()">Process Queue Batch</button>
      </div>
    </div>
    <div class="row">
      <select id="f-channel"><option value="email">email</option><option value="slack">slack</option><option value="web_form">web_form</option></select>
      <input id="f-sender" placeholder="sender@company.com" value="cto@acme-saas.io" style="min-width:200px;" />
      <input id="f-subject" placeholder="Subject" value="Need annual enterprise quote for 80 seats" style="flex:1;min-width:260px;" />
    </div>
    <div class="row">
      <textarea id="f-body" rows="2" style="width:100%;">We are migrating off a legacy tool and want a demo + pricing quote this week.</textarea>
    </div>
    <div class="row" style="align-items:center;">
      <button class="primary" onclick="submitTicket(false)">Enqueue Webhook (202)</button>
      <button onclick="submitTicket(true)">Enqueue + Triage Now</button>
      <span id="status-msg" style="color:var(--muted);font-size:13px;"></span>
    </div>
  </div>

  <table>
    <thead><tr><th>Ticket</th><th>Sender</th><th>Intent / Urgency</th><th>AI Summary & Recommended Action</th><th>Status</th><th>Attempts</th></tr></thead>
    <tbody id="rows"></tbody>
  </table>
</div>
<script>
function preset(kind) {
  if (kind === 'lead') {
    document.getElementById('f-channel').value = 'web_form';
    document.getElementById('f-sender').value = 'vp-eng@fintech.io';
    document.getElementById('f-subject').value = 'Interested in enterprise API pricing & demo';
    document.getElementById('f-body').value = 'Looking to integrate automated triage across 40k tickets/month. Can we schedule a quote?';
  } else if (kind === 'billing') {
    document.getElementById('f-channel').value = 'email';
    document.getElementById('f-sender').value = 'finance@retailco.com';
    document.getElementById('f-subject').value = 'Charged twice on Stripe invoice #4491';
    document.getElementById('f-body').value = 'Our card was charged twice today, unacceptable billing error—please refund ASAP.';
  } else if (kind === 'outage') {
    document.getElementById('f-channel').value = 'slack';
    document.getElementById('f-sender').value = 'ops@clientapp.com';
    document.getElementById('f-subject').value = 'Production webhook endpoint returning 500 error';
    document.getElementById('f-body').value = 'Our production checkout is down with HTTP 500 since 10 minutes ago, urgent help needed!';
  } else if (kind === 'fail') {
    document.getElementById('f-channel').value = 'email';
    document.getElementById('f-sender').value = 'test@fault-injection.dev';
    document.getElementById('f-subject').value = 'Simulated transient AI failure';
    document.getElementById('f-body').value = 'Testing retry & dead-letter queue behavior [simulate_failure].';
  }
}

async function submitTicket(sync) {
  const url = sync ? '/api/webhooks/triage?process=1' : '/api/webhooks/triage';
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      channel: document.getElementById('f-channel').value,
      sender: document.getElementById('f-sender').value,
      subject: document.getElementById('f-subject').value,
      body: document.getElementById('f-body').value,
      idempotency_key: 'ui-' + Date.now()
    })
  });
  const data = await res.json();
  document.getElementById('status-msg').textContent = `HTTP ${res.status} -> ${JSON.stringify(data).slice(0, 120)}`;
  refresh();
}

async function runWorker() {
  const res = await fetch('/api/worker/run', { method: 'POST' });
  const data = await res.json();
  document.getElementById('status-msg').textContent = `Worker batch: claimed=${data.claimed}, completed=${data.completed}, failed=${data.failed}`;
  refresh();
}

async function refresh() {
  const [mRes, tRes] = await Promise.all([fetch('/api/metrics'), fetch('/api/tickets')]);
  const m = await mRes.json();
  const t = await tRes.json();
  document.getElementById('m-total').textContent = m.total;
  document.getElementById('m-ok').textContent = m.completed;
  document.getElementById('m-wait').textContent = m.queued + m.processing + m.retrying;
  document.getElementById('m-dlq').textContent = m.dead_letter;
  document.getElementById('m-lat').textContent = m.avg_latency_ms + ' ms';

  document.getElementById('rows').innerHTML = t.tickets.map(row => {
    const tr = row.triage;
    const intent = tr ? `<strong>${tr.intent}</strong> · <span class="${tr.urgency}">${tr.urgency}</span> (${Math.round(tr.confidence * 100)}%)` : '<span style="color:#94a3b8">Pending worker…</span>';
    const summary = tr ? `${tr.summary}<br><span style="color:#38bdf8;font-size:12px;">→ ${tr.recommended_action}</span>` : (row.last_error ? `<span style="color:#fca5a5">${row.last_error}</span>` : row.subject);
    return `<tr>
      <td><code>${row.id.slice(0, 8)}</code><br><span style="color:#94a3b8;font-size:11px;">${row.channel}</span></td>
      <td>${row.sender}</td>
      <td>${intent}</td>
      <td>${summary}</td>
      <td><span class="pill ${row.status}">${row.status}</span></td>
      <td>${row.attempts}</td>
    </tr>`;
  }).join('');
}

refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
HTML;
    }
}

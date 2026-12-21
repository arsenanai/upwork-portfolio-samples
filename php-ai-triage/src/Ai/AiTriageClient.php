<?php

declare(strict_types=1);

namespace App\Ai;

use App\Domain\TriageResult;
use RuntimeException;

/**
 * Structured AI Triage agent client supporting OpenAI-compatible APIs with deterministic fallback.
 */
final class AiTriageClient
{
    public function __construct(
        private readonly ?string $apiKey = null,
        private readonly string $baseUrl = 'https://api.openai.com/v1',
        private readonly string $model = 'gpt-4o-mini',
        private readonly ?\Closure $httpTransport = null,
    ) {
    }

    public function classify(string $channel, string $subject, string $body): TriageResult
    {
        if (str_contains(strtolower($body), '[simulate_failure]')) {
            throw new RuntimeException('Simulated upstream LLM API 503 timeout');
        }

        if ($this->apiKey !== null && $this->apiKey !== '') {
            return $this->classifyViaLlm($channel, $subject, $body);
        }

        return $this->classifyLocally($channel, $subject, $body);
    }

    private function classifyViaLlm(string $channel, string $subject, string $body): TriageResult
    {
        $systemPrompt = implode("\n", [
            'You are a strict SaaS support and lead triage engine.',
            'Respond ONLY with valid JSON containing keys:',
            '- intent: one of sales_lead, billing_issue, bug_report, feature_request, account_access, general',
            '- urgency: one of low, medium, high, critical',
            '- sentiment: one of positive, neutral, frustrated',
            '- summary: concise 1-sentence summary',
            '- recommended_action: concrete next engineering/ops step',
            '- confidence: number between 0.0 and 1.0',
        ]);

        $payload = [
            'model' => $this->model,
            'temperature' => 0.1,
            'response_format' => ['type' => 'json_object'],
            'messages' => [
                ['role' => 'system', 'content' => $systemPrompt],
                ['role' => 'user', 'content' => "Channel: {$channel}\nSubject: {$subject}\nBody:\n{$body}"],
            ],
        ];

        $rawResponse = $this->httpTransport !== null
            ? ($this->httpTransport)($this->baseUrl . '/chat/completions', $payload, $this->apiKey)
            : $this->sendCurlRequest($this->baseUrl . '/chat/completions', $payload, $this->apiKey);

        $decoded = json_decode($rawResponse, true);
        if (!is_array($decoded)) {
            throw new RuntimeException('Malformed JSON response from LLM endpoint');
        }

        $content = $decoded['choices'][0]['message']['content'] ?? null;
        if (!is_string($content)) {
            throw new RuntimeException('Missing choices[0].message.content in LLM response');
        }

        $structured = json_decode($content, true);
        if (!is_array($structured)) {
            throw new RuntimeException('LLM message content is not valid JSON');
        }

        return TriageResult::fromValidatedArray($structured, 'openai:' . $this->model);
    }

    private function sendCurlRequest(string $url, array $payload, string $apiKey): string
    {
        $ch = curl_init($url);
        if ($ch === false) {
            throw new RuntimeException('Unable to initialize cURL');
        }

        curl_setopt_array($ch, [
            CURLOPT_POST => true,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_TIMEOUT => 15,
            CURLOPT_HTTPHEADER => [
                'Content-Type: application/json',
                'Authorization: Bearer ' . $apiKey,
            ],
            CURLOPT_POSTFIELDS => json_encode($payload, JSON_THROW_ON_ERROR),
        ]);

        $response = curl_exec($ch);
        $status = (int) curl_getinfo($ch, CURLINFO_HTTP_CODE);
        $err = curl_error($ch);
        curl_close($ch);

        if ($response === false || $status >= 400) {
            throw new RuntimeException("LLM HTTP {$status} error: {$err}");
        }

        return (string) $response;
    }

    private function classifyLocally(string $channel, string $subject, string $body): TriageResult
    {
        $text = strtolower($subject . ' ' . $body);

        $intent = match (true) {
            str_contains($text, 'pricing') || str_contains($text, 'enterprise') || str_contains($text, 'demo') || str_contains($text, 'quote') => 'sales_lead',
            str_contains($text, 'invoice') || str_contains($text, 'charged') || str_contains($text, 'refund') || str_contains($text, 'stripe') => 'billing_issue',
            str_contains($text, '500') || str_contains($text, 'crash') || str_contains($text, 'error') || str_contains($text, 'down') || str_contains($text, 'bug') => 'bug_report',
            str_contains($text, 'login') || str_contains($text, 'sso') || str_contains($text, 'password') || str_contains($text, 'locked') => 'account_access',
            str_contains($text, 'feature') || str_contains($text, 'integration') || str_contains($text, 'api') => 'feature_request',
            default => 'general',
        };

        $urgency = match (true) {
            str_contains($text, 'outage') || str_contains($text, 'down') || str_contains($text, 'production') || str_contains($text, 'urgent') => 'critical',
            str_contains($text, 'charged twice') || str_contains($text, 'blocked') || str_contains($text, 'asap') || $intent === 'sales_lead' => 'high',
            $intent === 'feature_request' => 'low',
            default => 'medium',
        };

        $sentiment = match (true) {
            str_contains($text, 'unacceptable') || str_contains($text, 'twice') || str_contains($text, 'broken') || str_contains($text, 'urgent') => 'frustrated',
            str_contains($text, 'love') || str_contains($text, 'excited') || str_contains($text, 'interested') => 'positive',
            default => 'neutral',
        };

        $action = match ($intent) {
            'sales_lead' => 'Route to Founders/AE Slack channel & schedule discovery call within 2h',
            'billing_issue' => 'Verify Stripe charge log and escalate to billing queue',
            'bug_report' => 'Create P1/P2 linear issue with request trace and assign on-call engineer',
            'account_access' => 'Verify domain SSO/session state and send secure reset link',
            'feature_request' => 'Tag in product backlog and send roadmap confirmation',
            default => 'Assign to Tier-1 support inbox',
        };

        return TriageResult::fromValidatedArray([
            'intent' => $intent,
            'urgency' => $urgency,
            'sentiment' => $sentiment,
            'summary' => sprintf('[%s] %s', $channel, trim($subject)),
            'recommended_action' => $action,
            'confidence' => 0.91,
        ], 'local-deterministic');
    }
}

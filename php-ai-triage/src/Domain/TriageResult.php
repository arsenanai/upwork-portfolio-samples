<?php

declare(strict_types=1);

namespace App\Domain;

use InvalidArgumentException;

/**
 * Validated structured output returned by the AI triage agent.
 */
final readonly class TriageResult
{
    public const ALLOWED_INTENTS = ['sales_lead', 'billing_issue', 'bug_report', 'feature_request', 'account_access', 'general'];
    public const ALLOWED_URGENCIES = ['low', 'medium', 'high', 'critical'];
    public const ALLOWED_SENTIMENTS = ['positive', 'neutral', 'frustrated'];

    public function __construct(
        public string $intent,
        public string $urgency,
        public string $sentiment,
        public string $summary,
        public string $recommendedAction,
        public float $confidence,
        public string $provider,
    ) {
    }

    /**
     * Validates untrusted JSON decoded from an LLM response against strict schema bounds.
     *
     * @param array<string, mixed> $data
     */
    public static function fromValidatedArray(array $data, string $provider): self
    {
        $intent = is_string($data['intent'] ?? null) ? strtolower(trim($data['intent'])) : '';
        if (!in_array($intent, self::ALLOWED_INTENTS, true)) {
            throw new InvalidArgumentException("Invalid triage intent: '{$intent}'");
        }

        $urgency = is_string($data['urgency'] ?? null) ? strtolower(trim($data['urgency'])) : '';
        if (!in_array($urgency, self::ALLOWED_URGENCIES, true)) {
            throw new InvalidArgumentException("Invalid triage urgency: '{$urgency}'");
        }

        $sentiment = is_string($data['sentiment'] ?? null) ? strtolower(trim($data['sentiment'])) : '';
        if (!in_array($sentiment, self::ALLOWED_SENTIMENTS, true)) {
            throw new InvalidArgumentException("Invalid triage sentiment: '{$sentiment}'");
        }

        $summary = is_string($data['summary'] ?? null) ? trim($data['summary']) : '';
        $action = is_string($data['recommended_action'] ?? null) ? trim($data['recommended_action']) : '';
        if ($summary === '' || $action === '') {
            throw new InvalidArgumentException('Summary and recommended_action must be non-empty strings');
        }

        $confidenceRaw = $data['confidence'] ?? null;
        if (!is_int($confidenceRaw) && !is_float($confidenceRaw)) {
            throw new InvalidArgumentException('Confidence must be numeric');
        }
        $confidence = (float) $confidenceRaw;
        if ($confidence < 0.0 || $confidence > 1.0) {
            throw new InvalidArgumentException('Confidence must be between 0.0 and 1.0');
        }

        return new self(
            intent: $intent,
            urgency: $urgency,
            sentiment: $sentiment,
            summary: mb_substr($summary, 0, 280),
            recommendedAction: mb_substr($action, 0, 280),
            confidence: round($confidence, 3),
            provider: $provider,
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function toArray(): array
    {
        return [
            'intent' => $this->intent,
            'urgency' => $this->urgency,
            'sentiment' => $this->sentiment,
            'summary' => $this->summary,
            'recommended_action' => $this->recommendedAction,
            'confidence' => $this->confidence,
            'provider' => $this->provider,
        ];
    }
}

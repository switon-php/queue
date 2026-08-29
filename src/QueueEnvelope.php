<?php

declare(strict_types=1);

namespace Switon\Queue;

use JsonSerializable;

use function array_filter;
use function get_object_vars;

/**
 * Queue message envelope.
 *
 * The runner receives the entire envelope. Put business data in body and transport
 * metadata in headers. Pushing fills the queue name, missing ID and timestamp.
 *
 * Road-signs:
 * - publishing and pulling messages: QueueInterface
 * - background job declaration: Queued
 *
 * @see \Switon\Queue\QueueInterface
 * @see \Switon\Queue\Attribute\Queued
 */
class QueueEnvelope implements JsonSerializable
{
    public string $message_id = '';
    public string $queue = '';

    /** Optional protocol/meta fields. */
    public ?string $type = null;
    public ?string $correlation_id = null;
    public ?string $reply_to = null;
    /** Optional protocol metadata. The Redis transport does not enforce message expiry. */
    public ?string $expiration = null;

    /** @var array<string, mixed> */
    public array $body = [];

    /** @var array<string, mixed> */
    public array $headers = [];

    public int $timestamp = 0;

    /**
     * Create a fresh envelope per logical message. Reusing it preserves an assigned ID and timestamp.
     *
     * @param array<string, mixed> $body
     * @param array<string, mixed> $headers
     */
    public static function of(array $body = [], array $headers = []): self
    {
        $envelope = new self();
        $envelope->body = $body;
        $envelope->headers = $headers;

        return $envelope;
    }

    /** @return array<string, mixed> */
    public function jsonSerialize(): array
    {
        return array_filter(get_object_vars($this), static fn (mixed $value): bool => $value !== null);
    }
}

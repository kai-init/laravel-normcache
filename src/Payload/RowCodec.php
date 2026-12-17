<?php

namespace NormCache\Payload;

use NormCache\Support\CacheSerializer;
use NormCache\Values\PrimaryKeyMetadata;

final readonly class RowCodec
{
    public function __construct(
        private CacheSerializer $serializer,
    ) {}

    public function encode(\stdClass $row, string $epoch): ?string
    {
        $attributes = (array) $row;
        foreach ($attributes as $value) {
            if (is_resource($value)) {
                return null;
            }
        }

        return $this->serializer->encode([$epoch, $attributes]);
    }

    /** A stale row returns null. A malformed row returns false. */
    public function decode(
        string $payload,
        string $epoch,
        PrimaryKeyMetadata $primaryKey,
        string $token,
    ): \stdClass|false|null {
        $data = $this->serializer->decode($payload);
        if (!is_array($data) || !is_string($data[0] ?? null) || !is_array($data[1] ?? null)
            || !$primaryKey->matchesToken($data[1][$primaryKey->column] ?? null, $token)) {
            return false;
        }

        return $data[0] === $epoch ? (object) $data[1] : null;
    }

    public function epoch(string $payload): ?string
    {
        $data = $this->serializer->decode($payload);

        return is_array($data) && is_string($data[0] ?? null) ? $data[0] : null;
    }
}

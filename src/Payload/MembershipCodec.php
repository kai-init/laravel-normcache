<?php

namespace NormCache\Payload;

use NormCache\Values\MembershipPayload;

final class MembershipCodec
{
    private const FORMAT = 6;

    /**
     * @param  list<string>  $ids
     */
    public function encode(
        string $epoch,
        string $generation,
        array $ids,
        ?string $tagVersion = null,
    ): string {
        $envelope = [
            'f' => self::FORMAT,
            'ep' => $epoch,
            'g' => $generation,
            'ids' => implode(',', $ids),
        ];

        if ($tagVersion !== null) {
            $envelope['tv'] = $tagVersion;
        }

        return json_encode($envelope, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
    }

    public function decode(string $payload): MembershipPayload
    {
        try {
            $envelope = json_decode($payload, true, flags: JSON_THROW_ON_ERROR);
        } catch (\JsonException) {
            return MembershipPayload::corrupt();
        }

        if (
            !is_array($envelope)
            || ($envelope['f'] ?? null) !== self::FORMAT
            || !is_string($envelope['ep'] ?? null)
            || !is_string($envelope['g'] ?? null)
            || !is_string($envelope['ids'] ?? null)
            || (array_key_exists('tv', $envelope) && !is_string($envelope['tv']))
        ) {
            return MembershipPayload::corrupt();
        }

        $ids = $envelope['ids'] === '' ? [] : explode(',', $envelope['ids']);

        return new MembershipPayload(
            valid: true,
            ids: $ids,
            epoch: $envelope['ep'],
            generation: $envelope['g'],
            tagVersion: $envelope['tv'] ?? null,
        );
    }
}

<?php

namespace NormCache\Tests\Unit;

use NormCache\Payload\MembershipCodec;
use NormCache\Payload\RowCodec;
use NormCache\Support\CacheSerializer;
use NormCache\Tests\UnitTestCase;
use NormCache\Values\PrimaryKeyMetadata;
use PHPUnit\Framework\Attributes\DataProvider;

final class PayloadCodecTest extends UnitTestCase
{
    #[DataProvider('serializers')]
    public function test_stream_columns_are_not_encoded(string $serializer): void
    {
        if ($serializer === 'igbinary' && !extension_loaded('igbinary')) {
            $this->markTestSkipped('igbinary is not installed.');
        }

        $stream = fopen('php://memory', 'w+');
        fwrite($stream, "binary\0payload");
        rewind($stream);
        $row = (object) ['id' => 1, 'payload' => $stream];
        $codec = new RowCodec(new CacheSerializer($serializer));

        try {
            $this->assertNull($codec->encode($row, '0'));
            $this->assertSame(0, ftell($stream));
            $this->assertSame("binary\0payload", stream_get_contents($stream));
        } finally {
            fclose($stream);
        }
    }

    public static function serializers(): array
    {
        return [['php'], ['igbinary']];
    }

    public function test_row_codec_owns_native_row_conversion(): void
    {
        $row = new \stdClass;
        $row->id = 7;
        $row->numeric = '007';
        $row->binary = "\x00\xff";
        $row->nullable = null;

        $codec = new RowCodec(new CacheSerializer('auto'));

        $metadata = new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER);
        $first = $codec->decode($codec->encode($row, '7'), '7', $metadata, 'i:7');
        $second = $codec->decode($codec->encode($row, '7'), '7', $metadata, 'i:7');

        $this->assertSame(['id', 'numeric', 'binary', 'nullable'], array_keys((array) $first));
        $this->assertSame(7, $first->id);
        $this->assertSame('007', $first->numeric);
        $this->assertSame("\x00\xff", $first->binary);
        $this->assertNull($first->nullable);
        $this->assertNotSame($first, $second);
    }

    public function test_unmarked_payloads_are_rejected(): void
    {
        $serializer = new CacheSerializer('php');
        $codec = new RowCodec($serializer);
        $encoded = $codec->encode((object) ['id' => 1], '0');

        $metadata = new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER);
        $this->assertInstanceOf(\stdClass::class, $codec->decode($encoded, '0', $metadata, 'i:1'));
        $this->assertFalse($codec->decode(substr($encoded, 1), '0', $metadata, 'i:1'));
        $this->assertNull($codec->decode($encoded, '1', $metadata, 'i:1'));
        $this->assertNull($serializer->decode(''));
    }

    public function test_php_serializer_treats_unserialize_warnings_as_invalid_payloads(): void
    {
        $serializer = new CacheSerializer('php');
        set_error_handler(static function (int $severity, string $message): never {
            throw new \ErrorException($message, 0, $severity);
        });

        try {
            $this->assertNull($serializer->decode('Pnot-serialized'));
        } finally {
            restore_error_handler();
        }
    }

    public function test_row_codec_rejects_a_non_canonical_primary_key_token(): void
    {
        $codec = new RowCodec(new CacheSerializer('auto'));
        $metadata = new PrimaryKeyMetadata('id', PrimaryKeyMetadata::INTEGER);
        $payload = $codec->encode((object) ['id' => 7], '9');

        $this->assertInstanceOf(\stdClass::class, $codec->decode($payload, '9', $metadata, 'i:7'));
        $this->assertFalse($codec->decode($payload, '9', $metadata, 's:7'));
    }

    public function test_membership_codec_preserves_order_duplicates_and_string_counters(): void
    {
        $codec = new MembershipCodec;
        $encoded = $codec->encode(
            epoch: '7',
            generation: '4',
            ids: ['i:42', 'i:7', 'i:42'],
            tagVersion: '3',
        );
        $decoded = $codec->decode($encoded);

        $this->assertTrue($decoded->valid);
        $this->assertSame(['i:42', 'i:7', 'i:42'], $decoded->ids);
        $this->assertSame('7', $decoded->epoch);
        $this->assertSame('4', $decoded->generation);
        $this->assertSame('3', $decoded->tagVersion);
        $this->assertFalse($codec->decode('{"f":3}')->valid);
    }

    public function test_membership_codec_round_trips_an_empty_membership(): void
    {
        $codec = new MembershipCodec;

        $decoded = $codec->decode($codec->encode('7', '4', []));

        $this->assertTrue($decoded->valid);
        $this->assertSame([], $decoded->ids);
        $this->assertSame('7', $decoded->epoch);
        $this->assertSame('4', $decoded->generation);
        $this->assertNull($decoded->tagVersion);
    }

    public function test_membership_codec_rejects_the_previous_array_id_layout(): void
    {
        $codec = new MembershipCodec;
        $previous = json_encode([
            'f' => 5,
            'ep' => '7',
            'g' => '4',
            'ids' => ['i:42', 'i:7'],
            'vec' => [],
        ], JSON_THROW_ON_ERROR);

        $this->assertFalse($codec->decode($previous)->valid);
    }
}

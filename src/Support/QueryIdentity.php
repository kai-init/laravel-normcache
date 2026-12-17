<?php

namespace NormCache\Support;

use NormCache\Values\TableIdentity;

final class QueryIdentity
{
    private const MAX_TAG_BYTES = 128;

    /**
     * @param  list<mixed>  $bindings
     */
    public function hash(
        string $route,
        string $rootHash,
        string $sql,
        array $bindings,
        string $namespace,
    ): string {
        $prepared = '';

        foreach ($bindings as $binding) {
            $prepared .= match (true) {
                is_int($binding) => '3:int' . strlen($digits = (string) $binding) . ':' . $digits,
                is_string($binding) => '6:string' . strlen($binding) . ':' . $binding,
                is_float($binding) => '5:float8:' . pack('E', $binding),
                $binding === null => '4:null0:',
                $binding instanceof \Stringable => '6:string' . strlen($string = (string) $binding) . ':' . $string,
                default => throw new \InvalidArgumentException('NormCache cannot hash an unsupported query binding.'),
            };
        }

        return hash('xxh128', TableIdentity::encodeFields([
            'nc-query',
            $route,
            $rootHash,
            $sql,
            $prepared,
            $namespace,
        ]));
    }

    public function namespace(?string $tag): string
    {
        return $tag === null ? 'u' : 'g' . $this->tagHash($tag);
    }

    public function tagHash(string $tag): string
    {
        if ($tag === '' || strlen($tag) > self::MAX_TAG_BYTES || !mb_check_encoding($tag, 'UTF-8')) {
            throw new \InvalidArgumentException(
                'NormCache tag must be non-empty valid UTF-8 and at most ' . self::MAX_TAG_BYTES . ' bytes.'
            );
        }

        return hash('xxh128', TableIdentity::encodeFields(['nc-tag', $tag]));
    }
}

// SDK audit 2026-10-11: deck snapshots / audit records carry u64 ids as
// JSON numbers (mostly > 2^53); plain JSON.parse rounded them silently.
import { describe, expect, it } from 'vitest';
import { parseJsonLossless } from '../src/_internal';

describe('parseJsonLossless', () => {
  it('keeps full-range u64 integers as bigint', () => {
    const v = parseJsonLossless(
      '{"daemon_origin": 18446744073709551557, "small": 42, "neg": -9007199254740993}',
    ) as Record<string, unknown>;
    expect(v.daemon_origin).toBe(18446744073709551557n);
    expect(v.small).toBe(42);
    expect(v.neg).toBe(-9007199254740993n);
    // The plain parser loses it.
    expect(BigInt((JSON.parse('{"x":18446744073709551557}') as { x: number }).x)).not.toBe(
      18446744073709551557n,
    );
  });

  it('matches JSON.parse on everything else', () => {
    const text =
      '{"a":[1,2.5,-0.25,1e3,true,false,null,"s\\"q\\u00e9"],"b":{},"c":[],"d":"9007199254740993"}';
    expect(parseJsonLossless(text)).toEqual(JSON.parse(text));
    expect(parseJsonLossless(' [ ] ')).toEqual([]);
  });

  it('rejects malformed input like JSON.parse', () => {
    for (const bad of ['{', '[1,]', '{"a" 1}', '01', '"open', '1 2']) {
      expect(() => parseJsonLossless(bad)).toThrow(SyntaxError);
    }
  });

  // Code review 2026-10-11 TS-2: `obj[key] = v` with key "__proto__"
  // swapped the prototype instead of making an own property.
  it('keeps a "__proto__" key as an own property, like JSON.parse', () => {
    const text = '{"__proto__":{"polluted":true},"a":1}';
    const got = parseJsonLossless(text) as Record<string, unknown>;
    const want = JSON.parse(text) as Record<string, unknown>;
    expect(Object.getPrototypeOf(got)).toBe(Object.prototype);
    expect(Object.keys(got)).toEqual(Object.keys(want));
    expect((got as { polluted?: unknown }).polluted).toBeUndefined();
    expect(Object.getOwnPropertyDescriptor(got, '__proto__')?.value).toEqual({ polluted: true });
  });

  // A long integer anywhere sends the whole text through the hand-written
  // parser; without one `JSON.parse` does the work. Both must agree with
  // `JSON.parse`, on values and on what they refuse.
  const BIG = '12345678901234567890';
  const both = (text: string) => [text, `[${BIG},${text}]`];

  it('agrees with JSON.parse on either path', () => {
    const good = [
      '0', '-0', '-1', '1.5', '-0.0', '1E5', '1e+5', '2e-3', '0e0', '123456789012345',
      '9007199254740991', '-9007199254740991', '12345678901234567890.5', '1234567890123456789e2',
      '""', '"a"', '"\\""', '"\\\\"', '"\\u00e9\\n\\/"', '"\u2028"', '"\ud83d\ude00"', '"\\ud800"',
      '{"a":1,"a":2}', '{"":{}}', '{"b":[],"a":[[],{}]}', ' {\t"a" :\r\n[ 1 , 2 ] } ',
      '{"2":1,"1":2}', 'true', 'false', 'null',
    ];
    for (const text of good) {
      for (const full of both(text)) {
        const got = parseJsonLossless(full);
        const want = JSON.parse(full);
        if (Array.isArray(got) && full !== text) {
          expect(got[0]).toBe(BigInt(BIG));
          got[0] = want[0];
        }
        expect(got, full).toStrictEqual(want);
        expect(JSON.stringify(got)).toBe(JSON.stringify(want));
      }
    }
  });

  it('refuses what JSON.parse refuses on either path', () => {
    const bad = [
      '', ' ', '{', '}', '[', '[1,]', '[,1]', '{"a":1,}', '{"a" 1}', '{a:1}', "{'a':1}", '[1 2]',
      '01', '-', '-a', '+1', '.5', '1.', '1.e3', '1e', '1e+', '0x10', 'NaN', 'tru', 'nul', 'undefined',
      '"', '"open', '"\\', '"\\"', '"\\x"', '"\\u12"', '"\n"', '"\t"', '\u00a01', '1 2', 'true false',
    ];
    for (const text of bad) {
      for (const full of both(text)) {
        expect(() => JSON.parse(full), full).toThrow(SyntaxError);
        expect(() => parseJsonLossless(full), full).toThrow(SyntaxError);
      }
    }
  });

  it('keeps the first unsafe integer and the last safe one apart', () => {
    expect(parseJsonLossless('[9007199254740991,9007199254740992,-9007199254740992]')).toEqual([
      9007199254740991,
      9007199254740992n,
      -9007199254740992n,
    ]);
  });
});

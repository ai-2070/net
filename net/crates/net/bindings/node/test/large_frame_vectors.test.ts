// SPDX-License-Identifier: MIT OR Apache-2.0
// Independent byte-layout check, not a native-mesh interoperability test.
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, it } from 'vitest'

it('pins the shared layout of an nRPC frame larger than one packet', () => {
  const fixture = JSON.parse(readFileSync(resolve(__dirname,
    '../../../tests/cross_lang_nrpc/golden_vectors_large_frame.json'), 'utf8'))
  expect(fixture.fragment_dispatch).toBe(0x17)
  const prefix = Buffer.from(fixture.frame_prefix_hex, 'hex')
  expect(prefix.length).toBe(32)
  expect(fixture.max_slice_bytes).toBe(fixture.max_packet_event_bytes - 32 - 13)
  const payload = Buffer.concat([
    Buffer.from(fixture.payload_prefix_hex, 'hex'),
    Buffer.alloc(fixture.body_length, fixture.body_byte),
  ])
  // Status, header count, body length: an ordinary RESPONSE payload.
  expect(payload.readUInt16LE(0)).toBe(0)
  expect(payload.readUInt8(2)).toBe(0)
  expect(payload.readUInt32LE(3)).toBe(fixture.body_length)
  expect(payload.length).toBe(fixture.payload_bytes)
  const size = fixture.max_slice_bytes
  expect(fixture.fragments.length).toBe(Math.ceil(payload.length / size))
  const assembled: Buffer[] = []
  for (const [index, fragment] of fixture.fragments.entries()) {
    expect(fragment.offset).toBe(index * size)
    const header = Buffer.alloc(13)
    header.writeUInt8(prefix[0], 0)
    header.writeUInt32LE(fixture.item, 1)
    header.writeUInt32LE(payload.length, 5)
    header.writeUInt32LE(index * size, 9)
    expect(header.toString('hex')).toBe(fragment.header_hex)
    const slice = payload.subarray(index * size, (index + 1) * size)
    expect(slice.length).toBe(fragment.slice_bytes)
    assembled.push(slice)
  }
  expect(Buffer.concat(assembled).equals(payload)).toBe(true)
})

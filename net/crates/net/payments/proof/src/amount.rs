// Included into `core::units`: what an amount's text says. Nothing here is assumed.
use vstd::string::StringSliceAdditionalSpecFns;
verus! {
// The type itself is as it is: only its `derive`s, serde's and thiserror's, are not read.
#[verifier::external_type_specification]
pub struct ExAmountError(AmountError);
impl View for AtomicAmount {
    type V = u128;
    closed spec fn view(&self) -> u128 { self.0 }
}
pub open spec fn is_digit(c: char) -> bool { '0' <= c <= '9' }
pub open spec fn all_digits(s: Seq<char>) -> bool { forall|i: int| 0 <= i < s.len() ==> is_digit(#[trigger] s[i]) }
/// The number that decimal digits say.
pub open spec fn value(s: Seq<char>) -> nat decreases s.len() {
    if s.len() == 0 { 0 } else { value(s.drop_last()) * 10 + (s.last() as nat - '0' as nat) as nat }
}
/// The documented grammar, without the upper bound.
pub open spec fn canonical(s: Seq<char>) -> bool { s.len() > 0 && all_digits(s) && (s.len() > 1 ==> s[0] != '0') }
/// The amount a text stands for, if it does for one.
pub open spec fn amount(s: Seq<char>) -> Option<u128> {
    if canonical(s) && value(s) <= u128::MAX { Some(value(s) as u128) } else { None }
}
pub open spec fn digit(n: nat) -> char { ('0' as nat + n) as u8 as char }
/// The decimal digits of a number, without leading zeros.
pub open spec fn decimal(n: nat) -> Seq<char> decreases n {
    if n < 10 { seq![digit(n)] } else { decimal(n / 10).push(digit(n % 10)) }
}

/// THEOREM. The canonical text of an amount is read back as that amount.
pub proof fn decimal_reads(n: nat)
    ensures canonical(decimal(n)), value(decimal(n)) == n, n > 0 ==> decimal(n)[0] != '0',
        n <= u128::MAX ==> amount(decimal(n)) == Some(n as u128),
    decreases n
{
    if n < 10 {
        assert(decimal(n).drop_last() =~= Seq::empty());
        assert(value(Seq::<char>::empty()) == 0);
        assert(decimal(n).last() == digit(n));
    } else {
        decimal_reads(n / 10);
        assert(decimal(n).drop_last() =~= decimal(n / 10));
        assert(decimal(n).last() == digit(n % 10));
        assert(decimal(n)[0] == decimal(n / 10)[0]);
        assert forall|i: int| 0 <= i < decimal(n).len() implies is_digit(#[trigger] decimal(n)[i]) by {
            if i < decimal(n / 10).len() { assert(decimal(n)[i] == decimal(n / 10)[i]); }
        }
    }
}
/// THEOREM. An amount has one text: what is accepted is the canonical text of its value.
pub proof fn one_text(s: Seq<char>)
    requires canonical(s)
    ensures decimal(value(s)) == s
    decreases s.len()
{
    let (p, d) = (s.drop_last(), (s.last() as nat - '0' as nat) as nat);
    assert(is_digit(s.last()));
    if p.len() == 0 {
        assert(value(p) == 0);
        assert(decimal(d) =~= s);
    } else {
        assert(p[0] == s[0]);
        assert forall|i: int| 0 <= i < p.len() implies is_digit(#[trigger] p[i]) by { assert(p[i] == s[i]); }
        one_text(p);
        if value(p) == 0 { assert(decimal(0)[0] == '0'); }
        assert(value(s) / 10 == value(p) && value(s) % 10 == d) by (nonlinear_arith) requires value(s) == value(p) * 10 + d, d < 10;
        assert(decimal(value(s)) =~= s);
    }
}
/// One byte for each character.
pub open spec fn same_bytes(s: &str) -> bool {
    s.spec_bytes().len() == s@.len() && forall|i: int| 0 <= i < s@.len() ==> #[trigger] s.spec_bytes()[i] == s@[i] as u8
}
proof fn digits_of_bytes(s: &str, bytes: Seq<u8>, digits: bool)
    requires bytes == s.spec_bytes(), digits == forall|i: int| 0 <= i < bytes.len() ==> vstd::std_specs::ascii::u8_is_ascii_digit(#[trigger] bytes[i])
    ensures digits == all_digits(s@), digits ==> same_bytes(s)
{
    broadcast use vstd::utf8::group_utf8_lib;
    if digits {
        let chars = Seq::new(bytes.len(), |i: int| bytes[i] as char);
        assert(vstd::utf8::is_ascii_chars(chars));
        vstd::utf8::is_ascii_chars_encode_utf8(chars);
        assert(vstd::utf8::encode_utf8(chars) =~= bytes);
        vstd::utf8::encode_utf8_decode_utf8(chars); vstd::utf8::encode_utf8_decode_utf8(s@);
        assert(chars == s@);
        assert forall|i: int| 0 <= i < s@.len() implies is_digit(#[trigger] s@[i]) by { assert(chars[i] == bytes[i] as char); }
    }
    if all_digits(s@) {
        assert(vstd::utf8::is_ascii_chars(s@));
        vstd::utf8::is_ascii_chars_encode_utf8(s@);
        assert forall|i: int| 0 <= i < bytes.len() implies vstd::std_specs::ascii::u8_is_ascii_digit(#[trigger] bytes[i]) by { assert(is_digit(s@[i])); }
    }
}
}

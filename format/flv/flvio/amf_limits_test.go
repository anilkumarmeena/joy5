package flvio

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

// allocDuring returns the bytes allocated while f runs.
func allocDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func wantParseErr(t *testing.T, err error, msg string) {
	t.Helper()
	if err == nil {
		t.Fatalf("parsed without error, want %q", msg)
	}
	for e, _ := err.(*AMFParseError); e != nil; e = e.Next {
		if e.Message == msg {
			return
		}
	}
	t.Fatalf("err = %v, want one with %q", err, msg)
}

// A 64 KB command made of nested strict arrays that each declare many
// elements used to allocate count*16 bytes per level, all live at once
// (13 GB for the whole payload with count 65535).
func TestAMF0NestedStrictArraysBounded(t *testing.T) {
	for _, tc := range []struct {
		count uint16
		err   string
	}{
		{0xffff, "strictarray.count.toobig"}, // more than the bytes left
		{0x0100, "toodeep"},                  // plausible count, deep nesting
	} {
		const size = 64 * 1024
		b := make([]byte, 0, size)
		for len(b)+5 <= size {
			b = append(b, strictarraymarker, 0, 0, byte(tc.count>>8), byte(tc.count))
		}
		for len(b) < size {
			b = append(b, nullmarker)
		}
		var err error
		alloc := allocDuring(func() { _, err = ParseAMFVals(b, false) })
		wantParseErr(t, err, tc.err)
		if alloc > 8<<20 {
			t.Fatalf("count %d: allocated %d MB parsing a 64 KB payload", tc.count, alloc>>20)
		}
	}
}

func TestAMF0StrictArrayCountBeyondData(t *testing.T) {
	// Count 1000 with three elements left.
	b := []byte{strictarraymarker, 0, 0, 0x03, 0xe8, nullmarker, nullmarker, nullmarker}
	var n int
	_, err := ParseAMF0Val(b, &n)
	wantParseErr(t, err, "strictarray.count.toobig")

	// An honest count still parses.
	b = []byte{strictarraymarker, 0, 0, 0, 2, booleanmarker, 1, nullmarker}
	n = 0
	v, err := ParseAMF0Val(b, &n)
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := v.(AMFArray); !ok || len(a) != 2 || a[0] != true || a[1] != nil {
		t.Fatalf("got %#v", v)
	}
}

// A strict array of nulls fills its memory as elements are parsed:
// about what the data holds, not what the count says.
func TestAMF0StrictArrayGrowsWithData(t *testing.T) {
	const elems = 60000
	b := []byte{strictarraymarker, 0, 0, byte(elems >> 8), byte(elems & 0xff)}
	b = append(b, make([]byte, elems)...)
	for i := 5; i < len(b); i++ {
		b[i] = nullmarker
	}
	var v interface{}
	var err error
	alloc := allocDuring(func() {
		var n int
		v, err = ParseAMF0Val(b, &n)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(v.(AMFArray)) != elems {
		t.Fatalf("got %d elements", len(v.(AMFArray)))
	}
	if alloc > 8<<20 {
		t.Fatalf("allocated %d MB for %d elements", alloc>>20, elems)
	}
}

// nestAMF0 nests an object depth levels deep: {"k": {"k": ... null}}.
func nestAMF0(depth int) []byte {
	var b []byte
	for i := 0; i < depth; i++ {
		b = append(b, objectmarker, 0, 1, 'k')
	}
	b = append(b, nullmarker)
	for i := 0; i < depth; i++ {
		b = append(b, 0, 0, objectendmarker)
	}
	return b
}

func TestAMF0Depth(t *testing.T) {
	var n int
	if _, err := ParseAMF0Val(nestAMF0(MaxAMFDepth), &n); err != nil {
		t.Fatalf("depth %d: %v", MaxAMFDepth, err)
	}
	n = 0
	_, err := ParseAMF0Val(nestAMF0(MaxAMFDepth+1), &n)
	wantParseErr(t, err, "toodeep")

	// Thousands of levels fail fast, without deep recursion.
	n = 0
	_, err = ParseAMF0Val(nestAMF0(20000), &n)
	wantParseErr(t, err, "toodeep")
}

// amf3U29 encodes v (< 2^29) as an AMF3 U29.
func amf3U29(v int) []byte {
	switch {
	case v < 1<<7:
		return []byte{byte(v)}
	case v < 1<<14:
		return []byte{byte(0x80 | v>>7), byte(v & 0x7f)}
	case v < 1<<21:
		return []byte{byte(0x80 | v>>14), byte(0x80 | (v>>7)&0x7f), byte(v & 0x7f)}
	}
	return []byte{byte(0x80 | v>>22), byte(0x80 | (v>>15)&0x7f), byte(0x80 | (v>>8)&0x7f), byte(v)}
}

// A six-byte AMF3 object declaring 2^25 sealed members used to allocate
// 512 MB for their names before reading any.
func TestAMF3SealedObjectCountBounded(t *testing.T) {
	// U29O-traits: inline (1), traits inline (1), not externalizable (0),
	// not dynamic (0), member count in the remaining bits.
	traits := (1<<25-1)<<4 | 0x3
	b := append([]byte{0x01, amf3objectmarker}, amf3U29(traits)...) // 0x01: AMF3 values follow
	b = append(b, 0x01)                                             // class name ""
	var err error
	alloc := allocDuring(func() { _, err = ParseAMFVals(b, true) })
	wantParseErr(t, err, "object.count.toobig")
	if alloc > 1<<20 {
		t.Fatalf("allocated %d KB parsing %d bytes", alloc>>10, len(b))
	}
}

func TestAMF3SealedObject(t *testing.T) {
	// Two sealed members a=1, b=true.
	traits := 2<<4 | 0x3
	b := append([]byte{amf3objectmarker}, amf3U29(traits)...)
	b = append(b, 0x01)           // class name ""
	b = append(b, 0x03, 'a')      // member names
	b = append(b, 0x03, 'b')      //
	b = append(b, 0x04, 0x01)     // integer 1
	b = append(b, amf3nullmarker) // null
	var n int
	v, err := ParseAMF3Val(b, &n)
	if err != nil {
		t.Fatal(err)
	}
	m := v.(AMFMap)
	if len(m) != 2 || m[0].K != "a" || m[0].V != 1 || m[1].K != "b" || m[1].V != nil {
		t.Fatalf("got %#v", m)
	}
}

// nestAMF3 nests a dynamic object depth levels deep: {k: {k: ... null}}.
func nestAMF3(depth int) []byte {
	var b []byte
	for i := 0; i < depth; i++ {
		b = append(b, amf3objectmarker, 0x0b, 0x01, 0x03, 'k') // dynamic, class "", key "k"
	}
	b = append(b, amf3nullmarker)
	for i := 0; i < depth; i++ {
		b = append(b, 0x01) // end of dynamic members
	}
	return b
}

func TestAMF3Depth(t *testing.T) {
	var n int
	if _, err := ParseAMF3Val(nestAMF3(MaxAMFDepth), &n); err != nil {
		t.Fatalf("depth %d: %v", MaxAMFDepth, err)
	}
	n = 0
	_, err := ParseAMF3Val(nestAMF3(MaxAMFDepth+1), &n)
	if err == nil || !strings.Contains(errChain(err), "toodeep") {
		t.Fatalf("err = %v, want toodeep", err)
	}
}

func errChain(err error) string {
	var s []string
	for e, _ := err.(*AMFParseError); e != nil; e = e.Next {
		s = append(s, e.Message)
	}
	return strings.Join(s, ",")
}

// amf0Keys returns n distinct 3-byte keys.
func amf0Keys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = string([]byte{byte('a' + i>>12&0x3f), byte('a' + i>>6&0x3f), byte('a' + i&0x3f)})
	}
	return keys
}

// Every key used to go through AMFMap.Set, a linear scan, so an object of
// n keys cost O(n^2): a 1 MB object of short keys took about 11 s to parse,
// a 64 KB pre-auth command about 150 ms. Parsing is now linear.
func TestAMFManyKeysParseFast(t *testing.T) {
	const size = 1 << 20
	keys := amf0Keys(size / 6)

	amf0Body := func() []byte {
		b := make([]byte, 0, size+16)
		for _, k := range keys {
			b = append(b, 0, byte(len(k)))
			b = append(b, k...)
			b = append(b, nullmarker)
		}
		return append(b, 0, 0, objectendmarker)
	}
	object := append([]byte{objectmarker}, amf0Body()...)
	ecma := append([]byte{ecmaarraymarker, 0, 0, 0, 0}, amf0Body()...)

	amf3 := []byte{amf3objectmarker, 0x0b, 0x01} // dynamic, class ""
	for _, k := range keys {
		amf3 = append(amf3, byte(len(k)<<1|1))
		amf3 = append(amf3, k...)
		amf3 = append(amf3, amf3nullmarker)
	}
	amf3 = append(amf3, 0x01)

	for _, tc := range []struct {
		name  string
		b     []byte
		parse func([]byte, *int) (interface{}, error)
	}{
		{"amf0 object", object, ParseAMF0Val},
		{"amf0 ecma array", ecma, ParseAMF0Val},
		{"amf3 object", amf3, ParseAMF3Val},
	} {
		start := time.Now()
		var n int
		v, err := tc.parse(tc.b, &n)
		took := time.Since(start)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		m := v.(AMFMap)
		if len(m) != len(keys) || m[0].K != keys[0] || m[len(m)-1].K != keys[len(keys)-1] {
			t.Fatalf("%s: got %d keys, want %d in order", tc.name, len(m), len(keys))
		}
		// Linear parsing takes tens of ms here, even with -race; the
		// quadratic one took over 10 s.
		if took > 2*time.Second {
			t.Fatalf("%s: parsing %d keys (%d KB) took %v", tc.name, len(keys), len(tc.b)>>10, took)
		}
	}
}

// A repeated key replaces the earlier value in place, as AMFMap.Set does,
// both before and after the builder starts indexing keys.
func TestAMFMapBuilderRepeatedKeys(t *testing.T) {
	for _, nkeys := range []int{3, amfMapScanKeys, amfMapScanKeys + 1, 100} {
		keys := amf0Keys(nkeys)
		var bld amfMapBuilder
		var want AMFMap
		for i, k := range keys {
			bld.set(k, i)
			want = want.Set(k, i)
		}
		for i, k := range keys {
			if i%3 == 0 {
				bld.set(k, -i)
				want = want.Set(k, -i)
			}
		}
		bld.set(keys[0], "last")
		want = want.Set(keys[0], "last")
		got := bld.result()
		if len(got) != len(want) {
			t.Fatalf("%d keys: got %d entries, want %d", nkeys, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%d keys: entry %d = %#v, want %#v", nkeys, i, got[i], want[i])
			}
		}
	}
	var empty amfMapBuilder
	if m := empty.result(); m == nil || len(m) != 0 {
		t.Fatalf("empty result = %#v, want AMFMap{}", m)
	}

	// The same through the parser: {a: 1, b: 2, a: 3} is {a: 3, b: 2}.
	b := []byte{objectmarker,
		0, 1, 'a', booleanmarker, 1,
		0, 1, 'b', nullmarker,
		0, 1, 'a', booleanmarker, 0,
		0, 0, objectendmarker}
	var n int
	v, err := ParseAMF0Val(b, &n)
	if err != nil {
		t.Fatal(err)
	}
	if m := v.(AMFMap); len(m) != 2 || m[0].K != "a" || m[0].V != false || m[1].K != "b" || m[1].V != nil {
		t.Fatalf("got %#v", v)
	}
}

// The dense part of an AMF3 array used to be skipped, so its elements were
// read as the values that follow the array.
func TestAMF3ArrayDense(t *testing.T) {
	b := []byte{amf3arraymarker, 3<<1 | 1}            // array, 3 dense elements
	b = append(b, 0x03, 'a', amf3integermarker, 0x07) // a: 7
	b = append(b, 0x01)                               // end of associative part
	b = append(b, amf3truemarker, amf3nullmarker)     // [true, null,
	b = append(b, amf3stringmarker, 0x03, 'x')        //  "x"]
	b = append(b, amf3integermarker, 0x05)            // then integer 5

	var vals []interface{}
	for n := 0; n < len(b); {
		v, err := ParseAMF3Val(b, &n)
		if err != nil {
			t.Fatal(err)
		}
		vals = append(vals, v)
	}
	if len(vals) != 2 {
		t.Fatalf("got %d values: %#v", len(vals), vals)
	}
	m := vals[0].(AMFMap)
	want := AMFMap{{"a", 7}, {"0", true}, {"1", nil}, {"2", "x"}}
	if len(m) != len(want) {
		t.Fatalf("array = %#v, want %#v", m, want)
	}
	for i := range want {
		if m[i] != want[i] {
			t.Fatalf("array = %#v, want %#v", m, want)
		}
	}
	if vals[1] != 5 {
		t.Fatalf("value after the array = %#v, want 5", vals[1])
	}

	// A dense count beyond the bytes left is refused before parsing.
	var n int
	_, err := ParseAMF3Val(append([]byte{amf3arraymarker}, append(amf3U29(1000<<1|1), 0x01, amf3nullmarker)...), &n)
	wantParseErr(t, err, "array.count.toobig")
}

// A dynamic AMF3 object carries its sealed members before its dynamic ones;
// they used to be skipped.
func TestAMF3DynamicObjectWithSealedMembers(t *testing.T) {
	traits := 1<<4 | 1<<3 | 0x3 // one sealed member, dynamic, inline traits
	b := append([]byte{amf3objectmarker}, amf3U29(traits)...)
	b = append(b, 0x01)                             // class name ""
	b = append(b, 0x03, 's')                        // sealed member name
	b = append(b, amf3integermarker, 0x01)          // s: 1
	b = append(b, 0x03, 'd', amf3integermarker, 2)  // d: 2
	b = append(b, 0x01)                             // end of dynamic members
	b = append(b, amf3stringmarker, 0x05, 'o', 'k') // next value
	var n int
	v, err := ParseAMF3Val(b, &n)
	if err != nil {
		t.Fatal(err)
	}
	m := v.(AMFMap)
	if len(m) != 2 || m[0] != (AMFKv{"s", 1}) || m[1] != (AMFKv{"d", 2}) {
		t.Fatalf("got %#v", m)
	}
	if next, err := ParseAMF3Val(b, &n); err != nil || next != "ok" {
		t.Fatalf("next value = %#v, %v; want \"ok\"", next, err)
	}
}

// AMF3 true and false are one marker byte each; the byte after one used to
// be swallowed with it.
func TestAMF3Booleans(t *testing.T) {
	b := []byte{amf3truemarker, amf3falsemarker, amf3integermarker, 0x09}
	var got []interface{}
	for n := 0; n < len(b); {
		v, err := ParseAMF3Val(b, &n)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	if len(got) != 3 || got[0] != true || got[1] != false || got[2] != 9 {
		t.Fatalf("got %#v, want [true false 9]", got)
	}
}

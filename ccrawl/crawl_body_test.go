package ccrawl

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

// A body is held long after it is read, so its slack is held too. These are the
// two ends of that: reserve the right amount up front when the far end says how
// much is coming, and give back the doubling slack when it does not.

func TestBodyHintTrustsContentLengthOnlySoFar(t *testing.T) {
	cases := []struct {
		name    string
		length  int64
		decoded bool
		want    int
	}{
		{"an ordinary page", 145 << 10, false, 145 << 10},
		{"no content length", -1, false, 0},
		{"a zero length body", 0, false, 0},
		{"a host claiming the whole cap", 10 << 20, false, int(maxBodyHint)},
		{"a decoded body, where the number is for the wire", 145 << 10, true, 0},
	}
	for _, c := range cases {
		resp := &http.Response{ContentLength: c.length}
		if got := bodyHint(resp, c.decoded); got != c.want {
			t.Fatalf("%s: reserved %d and should reserve %d", c.name, got, c.want)
		}
	}
}

func TestRightSizeGivesBackTheDoublingSlack(t *testing.T) {
	big := make([]byte, 100<<10, 400<<10)
	got := rightSize(big)
	if len(got) != len(big) {
		t.Fatalf("right sizing changed the body from %d bytes to %d", len(big), len(got))
	}
	if cap(got) != len(got) {
		t.Fatalf("a body of %d bytes still holds an array of %d", len(got), cap(got))
	}

	// Below the threshold the copy is not worth the memmove, so the body comes
	// back as it was rather than being copied for a few kilobytes.
	small := make([]byte, 100<<10, 110<<10)
	if got := rightSize(small); cap(got) != cap(small) {
		t.Fatal("a body with a few kilobytes of slack was copied anyway")
	}
}

func TestReadBodyKeepsWhatItReadWithAndWithoutALength(t *testing.T) {
	// The hint is a hint, and the case that has to keep working is the one it
	// cannot help with: a chunked response, where nothing says how much is
	// coming and the buffer grows the way it always did. Both come back byte
	// for byte or the saving is not worth having.
	want := strings.Repeat("page", 40<<10)
	for _, chunked := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !chunked {
				// net/http only works a length out for itself on a body small
				// enough to buffer, and this one is not, so it is said out
				// loud. Left off, the same write goes out chunked, which is
				// the other case.
				w.Header().Set("Content-Length", strconv.Itoa(len(want)))
			}
			_, _ = w.Write([]byte(want))
		}))
		resp, err := srv.Client().Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.ContentLength >= 0; got == chunked {
			t.Fatalf("chunked %v: the server sent a content length of %d", chunked, resp.ContentLength)
		}
		body, _, truncated, err := readBody(resp, DefaultMaxBody)
		_ = resp.Body.Close()
		srv.Close()
		if err != nil {
			t.Fatalf("chunked %v: %v", chunked, err)
		}
		if truncated {
			t.Fatalf("chunked %v: a %d byte body under a %d byte cap came back truncated", chunked, len(want), DefaultMaxBody)
		}
		if string(body) != want {
			t.Fatalf("chunked %v: read %d bytes and the body was %d", chunked, len(body), len(want))
		}
	}
}

func TestReadBodyStillDecodesAndStillTruncates(t *testing.T) {
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte(strings.Repeat("x", 200<<10)))
	_ = zw.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gz.Bytes())
	}))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	// Asking for identity keeps net/http from decoding it for us, so readBody
	// is the one doing the work and the Content-Length on the wire is the
	// compressed size, which is the case the hint has to ignore.
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, decoded, truncated, err := readBody(resp, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if !decoded {
		t.Fatal("a gzip body came back undecoded")
	}
	if !truncated {
		t.Fatal("a 200 KB body under a 64 KB cap came back whole")
	}
	if len(body) != 64<<10 {
		t.Fatalf("the cap is 64 KB and the body is %d bytes", len(body))
	}
}

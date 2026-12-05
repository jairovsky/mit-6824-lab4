package raft

import "testing"

func TestWalEmpty(t *testing.T) {
	w := newWalEmpty()

	if w.LastIndex() != -1 {
		t.Fatalf("%d", w.LastIndex())
	}

	w.Append(Log{0, ""})
	w.Append(Log{11, ""})
	w.Append(Log{22, ""})
	w.Append(Log{33, ""})
	w.Append(Log{44, ""})
	w.Append(Log{55, ""})

	if w.LastIndex() != 5 {
		t.Fatalf("fail")
	}

	if w.Get(5).Term != 55 {
		t.Fatalf("fail")
	}

	if w.Get(0).Term != 0 {
		t.Fatalf("fail")
	}

	w.DiscardTail(4)

	if w.LastIndex() != 5 {
		t.Fatalf("fail")
	}

	w.Append(Log{66, ""})

	if w.LastIndex() != 6 {
		t.Fatalf("fail")
	}

	if w.Term(4) != 44 {
		t.Fatalf("fail")
	}

	if w.Term(5) != 55 {
		t.Fatalf("fail")
	}

	if w.Get(5).Term != 55 {
		t.Fatalf("fail")
	}

	w.DiscardTail(5)

	if w.LastIndex() != 6 {
		t.Fatalf("fail")
	}

	if w.Term(6) != 66 {
		t.Fatalf("fail")
	}

}

func TestWal(t *testing.T) {

	w := newWal(99, 10)

	if w.LastIndex() != 99 {
		t.Fatalf("fail")
	}

	if w.Term(99) != 10 {
		t.Fatalf("fail")
	}

	w.Append(Log{11, ""}, Log{12, ""})

	if w.LastIndex() != 101 {
		t.Fatalf("fail")
	}

	if w.Term(101) != 12 {
		t.Fatalf("fail")
	}

	if w.Get(101).Term != 12 {
		t.Fatalf("fail")
	}
}

func TestWalDiscardAheadOfLastEntry(t *testing.T) {

	w := newWalEmpty()

	w.Append(Log{0, ""})
	w.Append(Log{11, ""})
	w.Append(Log{22, ""})

	w.DiscardAfter(2)
	w.DiscardAfter(2)

	if w.LastIndex() != 2 {
		t.Fatalf("fail")
	}

	w.DiscardAfter(3)
	w.DiscardAfter(4)
	w.DiscardAfter(5)

	if w.LastIndex() != 2 {
		t.Fatalf("fail")
	}
}

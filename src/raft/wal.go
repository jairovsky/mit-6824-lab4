package raft

import (
	"../labgob"
	"log"
)

// wal represents the Raft write-ahead log and provides
// functions to manipulate the log, while converting Raft index numbers
// to in-memory index numbers.
type wal struct {
	l     []Log
	ghost *ghost
}

// ghost represents the most recent entry that was deleted from memory
// after a snapshot has been taken
type ghost struct {
	index int
	term  int
}

func newWalEmpty() wal {
	w := wal{}
	w.l = make([]Log, 0)
	w.ghost = nil

	return w
}

func newWal(gi, gt int) wal {
	w := wal{}
	w.l = make([]Log, 0)
	w.ghost = &ghost{
		index: gi,
		term:  gt,
	}

	return w
}

func (w *wal) Encode(e *labgob.LabEncoder) {
	e.Encode(w.ghost != nil)
	if w.ghost != nil {
		e.Encode(w.ghost.index)
		e.Encode(w.ghost.term)
	}
	e.Encode(w.l)
}

func (w *wal) Decode(d *labgob.LabDecoder) error {
	hasGhost := false

	err := d.Decode(&hasGhost)
	if err != nil {
		return err
	}

	if hasGhost {
		w.ghost = &ghost{}
		err = d.Decode(&w.ghost.index)
		if err != nil {
			return err
		}
		err = d.Decode(&w.ghost.term)
		if err != nil {
			return err
		}
	}
	err = d.Decode(&w.l)
	if err != nil {
		return err
	}

	return nil
}

func (w *wal) LastIndex() int {

	return w.logicalIndex(len(w.l) - 1)
}

func (w *wal) GhostIndex() int {

	if w.ghost != nil {
		return w.ghost.index
	}

	return -1
}

func (w *wal) DiscardAfter(logicalIndex int) {

	w.l = w.l[:min(w.memoryIndex(logicalIndex)+1, len(w.l))]
}

func (w *wal) DiscardTail(stopAtLogicalIndex int) {

	sliceIndex := w.memoryIndex(stopAtLogicalIndex)
	log.Printf("discarding elements up to %d (%d)", stopAtLogicalIndex, sliceIndex)

	term := w.l[sliceIndex].Term

	w.ghost = &ghost{
		index: stopAtLogicalIndex,
		term:  term,
	}

	w.l = w.l[sliceIndex+1:]
}

func (w *wal) EntriesFrom(logicalIndex int) []Log {

	sliceIndex := max(0, w.memoryIndex(logicalIndex))

	entries := make([]Log, len(w.l)-sliceIndex)
	copy(entries, w.l[sliceIndex:])

	return entries
}

func (w *wal) Get(logicalIndex int) Log {
	return w.l[w.memoryIndex(logicalIndex)]
}

func (w *wal) Term(logicalIndex int) int {

	if w.ghost != nil && logicalIndex < w.ghost.index {
		log.Panicf("trying to access an item before ghost entry %d %d",
			logicalIndex, w.ghost.index)
	}

	if w.ghost != nil && logicalIndex == w.ghost.index {
		return w.ghost.term
	}

	x := w.memoryIndex(logicalIndex)
	if x == -1 {
		return -1
	}

	return w.l[x].Term
}

func (w *wal) Append(entries ...Log) {

	w.l = append(w.l, entries...)
}

func (w *wal) BinSearch(term, index int) int {
	i := binSearchEarliest(w.l, term, w.memoryIndex(index))

	return w.logicalIndex(i)
}

func (w *wal) memoryIndex(logicalIndex int) int {

	if w.ghost != nil {
		return logicalIndex - w.ghost.index - 1
	}

	return logicalIndex
}

func (w *wal) logicalIndex(sliceIndex int) int {

	if w.ghost != nil {
		return sliceIndex + w.ghost.index + 1
	}

	return sliceIndex
}

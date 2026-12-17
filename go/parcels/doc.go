// Package parcels keeps the rules of sending and receiving Parcels, over a store of the program's
// own: [Sender] repeats each Parcel until the receipt it waits for comes or its deadline passes;
// [Receiver] takes each once, answers every repeat and probe with its state, and remembers it as
// long as its sender may still ask.
//
// Neither calls a bus: the program publishes what they give, signed with a schedr.Signer, and hands
// them what it read, opened by a schedr.Reader. [MemorySent] and [MemoryReceived] are stores in
// memory, for tests and for programs that may forget as they end.
//
//	// Receiving: one item read on the federation's Parcel topic.
//	taken, err := receiver.Take(ctx, opened, time.Now())
//	if taken.Receipt != nil {
//		publish(taken.Receipt)
//	}
//	if taken.New {
//		// Handle it, then say what came of it.
//		receipt, err := receiver.Read(ctx, taken.Key, time.Now()) // or Refuse(..., "why")
//		publish(receipt)
//	}
package parcels

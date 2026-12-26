package main

import "errors"

// errPieceBufferPreallocateUnsupported reports that the platform or filesystem cannot provide a
// guaranteed upfront reservation for the piece-buffer backing file.
var errPieceBufferPreallocateUnsupported = errors.New("piece buffer preallocation is not supported")

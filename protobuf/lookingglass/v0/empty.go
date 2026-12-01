package v0

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Empty re-exports the well-known empty message so callers write pb.Empty
// exactly as with generated code.
type Empty = emptypb.Empty

// NewEmpty returns a fresh well-known empty message.
func NewEmpty() *Empty { return &emptypb.Empty{} }

var _ proto.Message = (*emptypb.Empty)(nil)

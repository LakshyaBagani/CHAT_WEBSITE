package media

import "time"

// TransferState moves only forward.
type TransferState string

const (
	Waiting  TransferState = "waiting" // for the old phone to scan the QR code
	Running  TransferState = "running"
	Uploaded TransferState = "uploaded" // the old phone has sent everything
	Closed   TransferState = "closed"
)

// Outcome says how a transfer was closed.
type Outcome string

const (
	Finished Outcome = "finished"
	Skipped  Outcome = "skipped"
	Expired  Outcome = "expired"
)

// Transfer is one row of transfers.
type Transfer struct {
	ID             TransferID
	User           UserID
	From           *DeviceID // nil until the old phone claims it
	To             DeviceID
	ToKind         DeviceKind
	ClaimHash      []byte
	ClaimExpiresAt *time.Time
	State          TransferState
	Outcome        *Outcome
	LastActiveAt   time.Time
}

// IsFrom says whether d is the old phone.
func (t Transfer) IsFrom(d DeviceID) bool { return t.From != nil && *t.From == d }

// PartState moves only forward.
type PartState string

const (
	PartUploading PartState = "uploading"
	PartReady     PartState = "ready"
	PartSaved     PartState = "saved" // by the new device; the object is gone
)

// TransferPart is one row of transfer_parts.
type TransferPart struct {
	Number int
	Size   int64
	State  PartState
}

package httpapi

import (
	"net/http"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/logging"
)

func (a *api) startTransfer(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	var body struct {
		ToDeviceID string `json:"to_device_id"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	if body.ToDeviceID != "" {
		to, err := parse[media.DeviceID](body.ToDeviceID, "to_device_id")
		if err != nil {
			return err
		}
		tr, err := a.Transfers.ToWebsite(r.Context(), c, to)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{"transfer_id": tr.ID, "state": tr.State})
		return nil
	}
	tr, claim, err := a.Transfers.ToPhone(r.Context(), c)
	if err != nil {
		return err
	}
	answer := map[string]any{"transfer_id": tr.ID, "state": tr.State}
	if !claim.QR.IsZero() {
		answer["qr"], answer["expires_at_ms"] = claim.QR.Reveal(), claim.ExpiresAt.UnixMilli()
	}
	writeJSON(w, http.StatusCreated, answer)
	return nil
}

func (a *api) claimTransfer(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	var body struct {
		QR string `json:"qr"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	tr, err := a.Transfers.Claim(r.Context(), c, logging.NewSecret(body.QR))
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"transfer_id": tr.ID, "state": tr.State})
	return nil
}

func transferID(r *http.Request) (media.TransferID, error) {
	return parse[media.TransferID](r.PathValue("id"), "transfer_id")
}

func transferPart(r *http.Request) (id media.TransferID, part int, err error) {
	if id, err = transferID(r); err != nil {
		return id, 0, err
	}
	part, err = partNumber(r)
	return id, part, err
}

func (a *api) transferStatus(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := transferID(r)
	if err != nil {
		return err
	}
	status, err := a.Transfers.Status(r.Context(), c, id)
	if err != nil {
		return err
	}
	type part struct {
		Part      int             `json:"part"`
		State     media.PartState `json:"state"`
		SizeBytes int64           `json:"size_bytes"`
	}
	parts := make([]part, len(status.Parts))
	for i, p := range status.Parts {
		parts[i] = part{p.Number, p.State, p.Size}
	}
	writeJSON(w, http.StatusOK, map[string]any{"state": status.State, "parts": parts, "total": status.Total})
	return nil
}

func (a *api) startPart(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := transferID(r)
	if err != nil {
		return err
	}
	var body struct {
		Part      int   `json:"part"`
		SizeBytes int64 `json:"size_bytes"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	u, err := a.Transfers.PartURL(r.Context(), c, id, body.Part, body.SizeBytes)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"url": u.Reveal()})
	return nil
}

func (a *api) partArrived(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, part, err := transferPart(r)
	if err != nil {
		return err
	}
	return noContent(w, a.Transfers.PartArrived(r.Context(), c, id, part))
}

func (a *api) allUploaded(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := transferID(r)
	if err != nil {
		return err
	}
	var body struct {
		Parts *int `json:"parts"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	if body.Parts == nil {
		return media.Refuse(media.Invalid, "parts is missing.")
	}
	return noContent(w, a.Transfers.AllUploaded(r.Context(), c, id, *body.Parts))
}

func (a *api) downloadPart(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, part, err := transferPart(r)
	if err != nil {
		return err
	}
	u, err := a.Transfers.Download(r.Context(), c, id, part)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"url": u.Reveal()})
	return nil
}

func (a *api) partSaved(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, part, err := transferPart(r)
	if err != nil {
		return err
	}
	return noContent(w, a.Transfers.PartSaved(r.Context(), c, id, part))
}

func (a *api) finishTransfer(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := transferID(r)
	if err != nil {
		return err
	}
	var body struct {
		Skipped bool `json:"skipped"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	return noContent(w, a.Transfers.Finish(r.Context(), c, id, body.Skipped))
}

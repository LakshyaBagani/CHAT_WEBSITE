package httpapi

import (
	"net/http"

	"github.com/LakshyaBagani/CHAT_WEBSITE/services/media/internal/media"
)

func (a *api) startUpload(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	key, err := parse[media.RetryKey](r.Header.Get("Idempotency-Key"), "Idempotency-Key")
	if err != nil {
		return err
	}
	var body struct {
		Kind      media.Kind `json:"kind"`
		SizeBytes int64      `json:"size_bytes"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	f, err := a.Files.Start(r.Context(), c.User, key, body.Kind, body.SizeBytes)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, map[string]any{"file_id": f.ID, "part_size": f.PartSize, "part_count": f.PartCount()})
	return nil
}

func (a *api) uploadedParts(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := parse[media.FileID](r.PathValue("file_id"), "file_id")
	if err != nil {
		return err
	}
	state, numbers, err := a.Files.Uploaded(r.Context(), c.User, id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"state": state, "uploaded": numbers})
	return nil
}

func (a *api) partURLs(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := parse[media.FileID](r.PathValue("file_id"), "file_id")
	if err != nil {
		return err
	}
	var body struct {
		Parts []int `json:"parts"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	list, err := a.Files.PartURLs(r.Context(), c.User, id, body.Parts)
	if err != nil {
		return err
	}
	type partURL struct {
		Part      int    `json:"part"`
		URL       string `json:"url"`
		SizeBytes int64  `json:"size_bytes"`
	}
	urls := make([]partURL, len(list))
	for i, p := range list {
		urls[i] = partURL{p.Number, p.URL.Reveal(), p.Size}
	}
	writeJSON(w, http.StatusOK, map[string]any{"urls": urls})
	return nil
}

func (a *api) completeUpload(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := parse[media.FileID](r.PathValue("file_id"), "file_id")
	if err != nil {
		return err
	}
	if err := a.Files.Complete(r.Context(), c.User, id); err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"state": media.Ready})
	return nil
}

func (a *api) download(w http.ResponseWriter, r *http.Request, _ media.Caller) error {
	id, err := parse[media.FileID](r.PathValue("file_id"), "file_id")
	if err != nil {
		return err
	}
	d, err := a.Files.Download(r.Context(), id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"url": d.URL.Reveal(), "size_bytes": d.Size, "expires_at_ms": d.ExpiresAt.UnixMilli()})
	return nil
}

func (a *api) askPhone(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	var body struct {
		FileID    string `json:"file_id"`
		MessageID string `json:"message_id"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	id, err := parse[media.FileID](body.FileID, "file_id")
	if err != nil {
		return err
	}
	message, err := parse[media.MessageID](body.MessageID, "message_id")
	if err != nil {
		return err
	}
	request, err := a.Requests.Ask(r.Context(), c, id, message)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"request_id": request})
	return nil
}

func (a *api) requestState(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := parse[media.RequestID](r.PathValue("request_id"), "request_id")
	if err != nil {
		return err
	}
	state, file, err := a.Requests.State(r.Context(), c, id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"state": state, "file_id": file})
	return nil
}

func (a *api) answerRequest(w http.ResponseWriter, r *http.Request, c media.Caller) error {
	id, err := parse[media.RequestID](r.PathValue("request_id"), "request_id")
	if err != nil {
		return err
	}
	var body struct {
		FileID *string `json:"file_id"`
	}
	if err := readJSON(r, &body); err != nil {
		return err
	}
	var file *media.FileID
	if body.FileID != nil {
		id, err := parse[media.FileID](*body.FileID, "file_id")
		if err != nil {
			return err
		}
		file = &id
	}
	return noContent(w, a.Requests.Answer(r.Context(), c, id, file))
}

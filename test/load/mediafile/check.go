package mediafile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"

	"golang.org/x/image/webp"
)

// most is how many pixels a phone decodes.
const most = 50_000_000

// Check opens a file as a phone does: it decodes pictures, and looks into clips,
// voice notes and documents. It returns ErrBroken for a wrong or cut one. A plain
// text that was cut is still a text: only its checksum tells.
func Check(mime string, data []byte) error {
	var err error
	switch mime {
	case "image/jpeg":
		if err = picture(data, jpeg.DecodeConfig, jpeg.Decode); err == nil && !bytes.HasSuffix(data, []byte{0xff, 0xd9}) {
			err = errors.New("the end is missing")
		}
	case "image/png":
		err = picture(data, png.DecodeConfig, png.Decode)
	case "image/webp":
		if err = webpFits(data); err == nil {
			err = picture(data, webp.DecodeConfig, webp.Decode)
		}
	case "image/gif":
		err = picture(data, gif.DecodeConfig, frames)
	case "video/mp4":
		err = checkMP4(data)
	case "audio/ogg":
		err = checkOpus(data)
	case "application/pdf":
		err = checkPDF(data)
	case "text/plain":
		err = checkText(data)
	default:
		err = errors.New("nobody can open this kind")
	}
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrBroken, mime, err)
	}
	return nil
}

func picture(data []byte, config func(io.Reader) (image.Config, error), decode func(io.Reader) (image.Image, error)) error {
	c, err := config(bytes.NewReader(data))
	if err != nil {
		return err
	}
	if c.Width < 1 || c.Height < 1 || c.Width > most/c.Height {
		return errors.New("nobody can show this size")
	}
	_, err = decode(bytes.NewReader(data))
	return err
}

// frames decodes all pictures of a GIF.
func frames(r io.Reader) (image.Image, error) {
	all, err := gif.DecodeAll(r)
	if err != nil {
		return nil, err
	}
	return all.Image[0], nil // there is always one
}

// webpFits follows the chunks to the end: the decoder stops behind the picture.
func webpFits(data []byte) error {
	const head = 12
	if len(data) < head || string(data[:4]) != "RIFF" || string(data[8:head]) != "WEBP" || int(binary.LittleEndian.Uint32(data[4:])) != len(data)-8 {
		return errors.New("it is no WebP, or not whole")
	}
	for rest := data[head:]; len(rest) > 0; {
		if len(rest) < 8 {
			return errors.New("a chunk is cut")
		}
		n := 8 + (int(binary.LittleEndian.Uint32(rest[4:]))+1)&^1
		if n > len(rest) {
			return errors.New("a chunk is cut")
		}
		rest = rest[n:]
	}
	return nil
}

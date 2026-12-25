package image_test

import (
	"context"
	"io"
	"reflect"
	"testing"

	"github.com/inexcession/tobiten/internal/image"
)

type stubCapPipeline struct {
	name         string
	decode       []image.Codec
	encode       []image.Codec
	placeholders []image.Codec
}

func (s stubCapPipeline) Name() string                      { return s.name }
func (s stubCapPipeline) DecodeFormats() []image.Codec      { return s.decode }
func (s stubCapPipeline) EncodeFormats() []image.Codec      { return s.encode }
func (s stubCapPipeline) PlaceholderFormats() []image.Codec { return s.placeholders }
func (s stubCapPipeline) RenderCover(context.Context, io.Reader, image.RenderOptions) (image.Result, error) {
	return image.Result{}, nil
}

func TestInspectObservedCodecs_SeparatesServerSupportFromObservation(t *testing.T) {
	// Nil and empty registries report unsupported for all observed codecs.
	var nilReg *image.Registry
	if got := nilReg.ServerCodecSupport(image.CodecJXL); got != image.CodecSupportUnsupported {
		t.Fatalf("nil registry support(jxl) = %q, want unsupported", got)
	}
	emptyReg := image.NewRegistry()
	if got := emptyReg.InspectObservedCodecs([]string{"jxl", "avif"}); !reflect.DeepEqual(got, []image.CodecCapability{
		{Codec: image.CodecJXL, ServerSupport: image.CodecSupportUnsupported},
		{Codec: image.CodecAVIF, ServerSupport: image.CodecSupportUnsupported},
	}) {
		t.Fatalf("empty registry capabilities = %+v", got)
	}

	// Tier-1-like registry: decodes jpeg/png/webp, placeholders jxl/avif, unsupported gif.
	tier1 := image.NewRegistry()
	if err := tier1.Register(stubCapPipeline{
		name:         "purego-stub",
		decode:       []image.Codec{image.CodecJPEG, image.CodecPNG, image.CodecWebP},
		encode:       []image.Codec{image.CodecJPEG},
		placeholders: []image.Codec{image.CodecJXL, image.CodecAVIF},
	}); err != nil {
		t.Fatal(err)
	}
	input := []string{" JXL ", "image/avif", "jxl", "", "jpg", "gif"}
	got := tier1.InspectObservedCodecs(input)
	want := []image.CodecCapability{
		{Codec: image.CodecJXL, ServerSupport: image.CodecSupportPlaceholder},
		{Codec: image.CodecAVIF, ServerSupport: image.CodecSupportPlaceholder},
		{Codec: image.CodecJPEG, ServerSupport: image.CodecSupportDecode},
		{Codec: image.Codec("gif"), ServerSupport: image.CodecSupportUnsupported},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tier1 capabilities = %+v, want %+v", got, want)
	}
	if input[0] != " JXL " {
		t.Fatalf("InspectObservedCodecs mutated input: %v", input)
	}

	// Adding a decode-capable pipeline upgrades jxl from placeholder to decode while leaving avif placeholder.
	if err := tier1.Register(stubCapPipeline{
		name:   "jxl-decoder",
		decode: []image.Codec{image.CodecJXL},
		encode: []image.Codec{image.CodecJPEG},
	}); err != nil {
		t.Fatal(err)
	}
	if got := tier1.ServerCodecSupport(image.CodecJXL); got != image.CodecSupportDecode {
		t.Fatalf("after decoder registration jxl = %q, want decode", got)
	}
	if got := tier1.ServerCodecSupport(image.CodecAVIF); got != image.CodecSupportPlaceholder {
		t.Fatalf("after decoder registration avif = %q, want placeholder", got)
	}
}

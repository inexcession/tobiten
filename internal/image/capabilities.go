package image

import "slices"

// CodecSupport classifies how the server's registered image pipelines handle an
// observed source image codec. It is strictly a server-side capability signal
// and never implies client decoding support or Accept negotiation results.
type CodecSupport string

const (
	// CodecSupportDecode reports that at least one registered pipeline can decode the codec.
	CodecSupportDecode CodecSupport = "decode"
	// CodecSupportPlaceholder reports that no registered pipeline can decode the codec,
	// but at least one pipeline advertises fallback placeholder cover rendering for it.
	CodecSupportPlaceholder CodecSupport = "placeholder"
	// CodecSupportUnsupported reports that no registered pipeline can decode or render
	// a placeholder for the codec.
	CodecSupportUnsupported CodecSupport = "unsupported"
)

// CodecCapability pairs a canonical observed codec with the server's current
// pipeline support level. Client capability is intentionally excluded because it
// cannot be inferred from stored asset diagnostics.
type CodecCapability struct {
	Codec         Codec        `json:"codec"`
	ServerSupport CodecSupport `json:"server_support"`
}

// ServerCodecSupport returns how r's currently registered pipelines handle codec.
// A nil or empty registry reports CodecSupportUnsupported.
func (r *Registry) ServerCodecSupport(codec Codec) CodecSupport {
	norm := NormalizeCodec(string(codec))
	if r == nil || norm == "" {
		return CodecSupportUnsupported
	}
	if slices.Contains(r.DecodeFormats(), norm) {
		return CodecSupportDecode
	}
	if slices.Contains(r.PlaceholderFormats(), norm) {
		return CodecSupportPlaceholder
	}
	return CodecSupportUnsupported
}

// InspectObservedCodecs maps observed source codec names (such as
// domain.AssetCompatibilityDiagnostics.ImageCodecs) to server-side decode and
// placeholder availability without mutating the input or inferring client support.
// Empty names are skipped and duplicates are removed preserving first-seen order.
func (r *Registry) InspectObservedCodecs(observed []string) []CodecCapability {
	out := make([]CodecCapability, 0, len(observed))
	seen := make(map[Codec]struct{}, len(observed))
	var decodeFormats, placeholderFormats []Codec
	if r != nil {
		decodeFormats = r.DecodeFormats()
		placeholderFormats = r.PlaceholderFormats()
	}
	for _, raw := range observed {
		c := NormalizeCodec(raw)
		if c == "" {
			continue
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		support := CodecSupportUnsupported
		switch {
		case slices.Contains(decodeFormats, c):
			support = CodecSupportDecode
		case slices.Contains(placeholderFormats, c):
			support = CodecSupportPlaceholder
		}
		out = append(out, CodecCapability{
			Codec:         c,
			ServerSupport: support,
		})
	}
	return out
}

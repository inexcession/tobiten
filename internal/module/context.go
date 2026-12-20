package module

import "context"

type resolvedModuleCtxKey struct{}

// WithResolvedModule records the canonical module name resolved for the HTTP route
// so module-scoped authenticators can enforce strict module boundaries instead of
// classifying external URL prefixes.
func WithResolvedModule(ctx context.Context, moduleName string) context.Context {
	if ctx == nil || moduleName == "" {
		return ctx
	}
	return context.WithValue(ctx, resolvedModuleCtxKey{}, moduleName)
}

// ResolvedModuleFromContext returns the module name resolved for the request route,
// or ("", false) if no unique module was resolved.
func ResolvedModuleFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	name, ok := ctx.Value(resolvedModuleCtxKey{}).(string)
	if !ok || name == "" {
		return "", false
	}
	return name, true
}

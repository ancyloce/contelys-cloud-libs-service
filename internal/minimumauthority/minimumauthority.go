// Package minimumauthority holds the route of the shared operation that installs a minimum
// authority version (ADR 0068, contracts/openapi/shared/minimum-authority-version.yaml), which the
// write barrier serves and whose paths name a principal or a membership that no span keeps.
package minimumauthority

const (
	// Collection is the path under which every path of the operation lies.
	Collection = "/internal/v1/minimum-authority-versions/"
	// Route is the operation's route, as its contract names it.
	Route = Collection + "{kind}/{id}"
)

// Package crds holds the kworkflow.dev CRDs that controller-gen writes here, so code can
// check an object against them the way the API server does.
package crds

import "embed"

//go:embed kworkflow.dev_*.yaml
var FS embed.FS

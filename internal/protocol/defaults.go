// Package protocol contains shared protocol settings used across admission layers.
package protocol

import "time"

// DefaultLeaseTTL is the grant lifetime selected by an unset ResourceConfig.LeaseTTL.
const DefaultLeaseTTL = 30 * time.Second

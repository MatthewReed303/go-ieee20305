// SPDX-License-Identifier: MIT

package interop

// The ieee20305-interop images the suite runs against, pinned by the digests
// of release v0.4.5 (its manifest.json; container contract 0.3). The environment variable named
// beside each overrides it, for example with a locally built image. The
// Interop workflow pins the same digests (TestWorkflowPins).
const (
	// EnvoyImage is ANU Envoy v2.6.0, an IEEE 2030.5 / CSIP-AUS server.
	// Override: IEEE20305_INTEROP_ENVOY_IMAGE.
	EnvoyImage = "ghcr.io/otfabric/ieee20305-interop-envoy@sha256:08f0f7e3ed76e13ad6a3d361e37f5bab9325bb7cbdf875935ea92d781b969a63"
	// GridAPPSDImage is the GridAPPS-D server v0.20.0 and client v0.1.0.
	// Override: IEEE20305_INTEROP_GRIDAPPSD_IMAGE.
	GridAPPSDImage = "ghcr.io/otfabric/ieee20305-interop-gridappsd@sha256:93a288d64fdaa3cfd0ed4f2e552900a17ca5fbff23275de3d1600a5fa6a8bbcb"
	// Py20305Image is the client of py20305 v1.2.0.
	// Override: IEEE20305_INTEROP_PY20305_IMAGE.
	Py20305Image = "ghcr.io/otfabric/ieee20305-interop-py20305@sha256:21769bf2aa8687e8a419dafb0cd65a36cffe5e61ac71d470071c578c5e6998c7"
	// EPRIImage is the client of the EPRI IEEE 2030.5 client v0.2.11.
	// Override: IEEE20305_INTEROP_EPRI_IMAGE.
	EPRIImage = "ghcr.io/otfabric/ieee20305-interop-epri@sha256:a3bc088dbdd8a666049a47b835fb1e428db2c34cda99decd87a8b0fc7e465b07"
)

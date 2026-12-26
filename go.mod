module github.com/aeondera/traefik-murmel

// Kept low on purpose: the plugin is interpreted by Yaegi inside Traefik,
// not compiled, and must not rely on language features newer than what the
// Yaegi bundled with a reasonably current Traefik understands.
go 1.22

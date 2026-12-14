package engine

// Error is an engine error carrying a Hrana-style error code.
type Error struct {
	Code         string
	ExtendedCode string
	Message      string
}

func (e *Error) Error() string { return e.Message }

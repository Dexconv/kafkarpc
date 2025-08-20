package kafkarpc

import "log"

type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

// StdLogger is a simple logger backed by the stdlib log package.
// If Debug is true, Debugf logs at Info level; otherwise it's suppressed.
// Users can plug a zap/zerolog adapter instead.
type StdLogger struct{ Debug bool }

func (l StdLogger) Debugf(f string, a ...any) {
	if l.Debug {
		log.Printf("[DEBUG] "+f, a...)
	}
}
func (l StdLogger) Infof(f string, a ...any)  { log.Printf("[INFO] "+f, a...) }
func (l StdLogger) Warnf(f string, a ...any)  { log.Printf("[WARN] "+f, a...) }
func (l StdLogger) Errorf(f string, a ...any) { log.Printf("[ERROR] "+f, a...) }

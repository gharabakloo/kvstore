// Package log provides a structured logging system with configurable levels and outputs.
package log

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Level represents the severity of a log message.
type Level int

const (
	// LevelDebug is for detailed debugging information.
	LevelDebug Level = iota
	// LevelInfo is for general informational messages.
	LevelInfo
	// LevelWarn is for warning messages.
	LevelWarn
	// LevelError is for error messages.
	LevelError
	// LevelFatal is for fatal errors that cause the program to exit.
	LevelFatal
	// LevelOff disables all logging.
	LevelOff
)

// String returns the string representation of a log level.
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	case LevelFatal:
		return "FATAL"
	case LevelOff:
		return "OFF"
	default:
		return "UNKNOWN"
	}
}

// ParseLevel parses a string into a Level.
func ParseLevel(s string) Level {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "DEBUG":
		return LevelDebug
	case "INFO":
		return LevelInfo
	case "WARN", "WARNING":
		return LevelWarn
	case "ERROR":
		return LevelError
	case "FATAL":
		return LevelFatal
	case "OFF", "NONE":
		return LevelOff
	default:
		return LevelInfo
	}
}

// Output represents where logs are written.
type Output int

const (
	// OutputStdout writes to standard output.
	OutputStdout Output = 1 << iota
	// OutputStderr writes to standard error.
	OutputStderr
	// OutputFile writes to a file.
	OutputFile
)

// Format represents the log output format.
type Format int

const (
	// FormatText outputs human-readable text logs.
	FormatText Format = iota
	// FormatJSON outputs JSON-formatted logs.
	FormatJSON
)

// Config holds logging configuration.
type Config struct {
	// Level is the minimum log level to output.
	Level Level
	// Output specifies where to write logs (can be combined with |).
	Output Output
	// Format specifies the output format.
	Format Format
	// FilePath is the path to the log file (required if OutputFile is set).
	FilePath string
	// MaxFileSizeMB is the maximum size of the log file before rotation.
	MaxFileSizeMB int
	// MaxBackups is the number of old log files to keep.
	MaxBackups int
	// IncludeCaller includes file:line in log output.
	IncludeCaller bool
	// Component is an optional component name to include in logs.
	Component string
}

// DefaultConfig returns a default logging configuration.
func DefaultConfig() Config {
	return Config{
		Level:         LevelInfo,
		Output:        OutputStdout,
		Format:        FormatText,
		MaxFileSizeMB: 100,
		MaxBackups:    5,
		IncludeCaller: false,
	}
}

// LocalConfig returns a configuration suitable for local development.
func LocalConfig() Config {
	return Config{
		Level:         LevelDebug,
		Output:        OutputStdout,
		Format:        FormatText,
		IncludeCaller: true,
	}
}

// DevConfig returns a configuration suitable for development environment.
func DevConfig() Config {
	return Config{
		Level:         LevelDebug,
		Output:        OutputStdout | OutputFile,
		Format:        FormatText,
		FilePath:      "/tmp/kvstore/logs/kvstore.log",
		MaxFileSizeMB: 50,
		MaxBackups:    3,
		IncludeCaller: true,
	}
}

// StageConfig returns a configuration suitable for staging environment.
func StageConfig() Config {
	return Config{
		Level:         LevelInfo,
		Output:        OutputStdout | OutputFile,
		Format:        FormatJSON,
		FilePath:      "/var/log/kvstore/kvstore.log",
		MaxFileSizeMB: 100,
		MaxBackups:    5,
		IncludeCaller: false,
	}
}

// ProductionConfig returns a configuration suitable for production environment.
func ProductionConfig() Config {
	return Config{
		Level:         LevelWarn,
		Output:        OutputFile,
		Format:        FormatJSON,
		FilePath:      "/var/log/kvstore/kvstore.log",
		MaxFileSizeMB: 200,
		MaxBackups:    10,
		IncludeCaller: false,
	}
}

// Logger provides structured logging functionality.
type Logger struct {
	mu        sync.RWMutex
	config    Config
	writers   []io.Writer
	file      *os.File
	fileSize  int64
	component string
	fields    map[string]interface{}
}

// global default logger
var (
	defaultLogger *Logger
	defaultMu     sync.RWMutex
)

func init() {
	defaultLogger = New(DefaultConfig())
}

// New creates a new Logger with the given configuration.
func New(cfg Config) *Logger {
	l := &Logger{
		config:    cfg,
		component: cfg.Component,
		fields:    make(map[string]interface{}),
	}
	l.setupWriters()
	return l
}

// Init initializes the global logger with the given configuration.
func Init(cfg Config) error {
	defaultMu.Lock()
	defer defaultMu.Unlock()

	// Close existing file if any
	if defaultLogger != nil && defaultLogger.file != nil {
		defaultLogger.file.Close()
	}

	defaultLogger = New(cfg)
	return nil
}

// SetLevel sets the log level for the global logger.
func SetLevel(level Level) {
	defaultMu.Lock()
	defer defaultMu.Unlock()
	defaultLogger.config.Level = level
}

// GetLevel returns the current log level of the global logger.
func GetLevel() Level {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultLogger.config.Level
}

// setupWriters configures the output writers based on config.
func (l *Logger) setupWriters() {
	l.writers = nil

	if l.config.Output&OutputStdout != 0 {
		l.writers = append(l.writers, os.Stdout)
	}
	if l.config.Output&OutputStderr != 0 {
		l.writers = append(l.writers, os.Stderr)
	}
	if l.config.Output&OutputFile != 0 && l.config.FilePath != "" {
		if err := l.openLogFile(); err != nil {
			// Fallback to stdout if file open fails
			fmt.Fprintf(os.Stderr, "Failed to open log file %s: %v, falling back to stdout\n", l.config.FilePath, err)
			l.writers = append(l.writers, os.Stdout)
		}
	}

	// Ensure at least one writer
	if len(l.writers) == 0 {
		l.writers = append(l.writers, os.Stdout)
	}
}

// openLogFile opens the log file for writing.
func (l *Logger) openLogFile() error {
	// Create directory if needed
	dir := filepath.Dir(l.config.FilePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create log directory: %w", err)
	}

	f, err := os.OpenFile(l.config.FilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}

	// Get current file size
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}

	l.file = f
	l.fileSize = info.Size()
	l.writers = append(l.writers, f)
	return nil
}

// rotateLogFile rotates the log file if it exceeds the max size.
func (l *Logger) rotateLogFile() error {
	if l.file == nil || l.config.MaxFileSizeMB <= 0 {
		return nil
	}

	maxBytes := int64(l.config.MaxFileSizeMB) * 1024 * 1024
	if l.fileSize < maxBytes {
		return nil
	}

	// Close current file
	l.file.Close()

	// Rotate existing backups
	for i := l.config.MaxBackups - 1; i > 0; i-- {
		oldPath := fmt.Sprintf("%s.%d", l.config.FilePath, i)
		newPath := fmt.Sprintf("%s.%d", l.config.FilePath, i+1)
		os.Rename(oldPath, newPath)
	}

	// Rename current to .1
	os.Rename(l.config.FilePath, l.config.FilePath+".1")

	// Remove writers that reference the old file
	newWriters := make([]io.Writer, 0, len(l.writers))
	for _, w := range l.writers {
		if w != l.file {
			newWriters = append(newWriters, w)
		}
	}
	l.writers = newWriters

	// Open new file
	return l.openLogFile()
}

// With returns a new logger with additional fields.
func (l *Logger) With(key string, value interface{}) *Logger {
	l.mu.RLock()
	defer l.mu.RUnlock()

	newFields := make(map[string]interface{}, len(l.fields)+1)
	for k, v := range l.fields {
		newFields[k] = v
	}
	newFields[key] = value

	return &Logger{
		config:    l.config,
		writers:   l.writers,
		file:      l.file,
		fileSize:  l.fileSize,
		component: l.component,
		fields:    newFields,
	}
}

// WithComponent returns a new logger with a component name.
func (l *Logger) WithComponent(component string) *Logger {
	l.mu.RLock()
	defer l.mu.RUnlock()

	newFields := make(map[string]interface{}, len(l.fields))
	for k, v := range l.fields {
		newFields[k] = v
	}

	return &Logger{
		config:    l.config,
		writers:   l.writers,
		file:      l.file,
		fileSize:  l.fileSize,
		component: component,
		fields:    newFields,
	}
}

// log writes a log message at the specified level.
func (l *Logger) log(level Level, msg string, args ...interface{}) {
	if level < l.config.Level {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// Format message
	if len(args) > 0 {
		msg = fmt.Sprintf(msg, args...)
	}

	// Build log entry
	var entry string
	timestamp := time.Now().Format("2006-01-02T15:04:05.000Z07:00")

	if l.config.Format == FormatJSON {
		entry = l.formatJSON(timestamp, level, msg)
	} else {
		entry = l.formatText(timestamp, level, msg)
	}

	// Write to all outputs
	entryBytes := []byte(entry + "\n")
	for _, w := range l.writers {
		w.Write(entryBytes)
	}

	// Update file size and check rotation
	if l.file != nil {
		l.fileSize += int64(len(entryBytes))
		l.rotateLogFile()
	}

	// Exit on fatal
	if level == LevelFatal {
		os.Exit(1)
	}
}

// formatText formats a log entry as text.
func (l *Logger) formatText(timestamp string, level Level, msg string) string {
	var sb strings.Builder
	sb.WriteString(timestamp)
	sb.WriteString(" [")
	sb.WriteString(level.String())
	sb.WriteString("]")

	if l.component != "" {
		sb.WriteString(" [")
		sb.WriteString(l.component)
		sb.WriteString("]")
	}

	if l.config.IncludeCaller {
		_, file, line, ok := runtime.Caller(3)
		if ok {
			sb.WriteString(" ")
			sb.WriteString(filepath.Base(file))
			sb.WriteString(":")
			sb.WriteString(fmt.Sprintf("%d", line))
		}
	}

	sb.WriteString(" ")
	sb.WriteString(msg)

	// Add fields
	for k, v := range l.fields {
		sb.WriteString(" ")
		sb.WriteString(k)
		sb.WriteString("=")
		sb.WriteString(fmt.Sprintf("%v", v))
	}

	return sb.String()
}

// formatJSON formats a log entry as JSON.
func (l *Logger) formatJSON(timestamp string, level Level, msg string) string {
	var sb strings.Builder
	sb.WriteString(`{"time":"`)
	sb.WriteString(timestamp)
	sb.WriteString(`","level":"`)
	sb.WriteString(level.String())
	sb.WriteString(`"`)

	if l.component != "" {
		sb.WriteString(`,"component":"`)
		sb.WriteString(escapeJSON(l.component))
		sb.WriteString(`"`)
	}

	if l.config.IncludeCaller {
		_, file, line, ok := runtime.Caller(3)
		if ok {
			sb.WriteString(`,"caller":"`)
			sb.WriteString(filepath.Base(file))
			sb.WriteString(":")
			sb.WriteString(fmt.Sprintf("%d", line))
			sb.WriteString(`"`)
		}
	}

	sb.WriteString(`,"msg":"`)
	sb.WriteString(escapeJSON(msg))
	sb.WriteString(`"`)

	// Add fields
	for k, v := range l.fields {
		sb.WriteString(`,"`)
		sb.WriteString(escapeJSON(k))
		sb.WriteString(`":`)
		switch val := v.(type) {
		case string:
			sb.WriteString(`"`)
			sb.WriteString(escapeJSON(val))
			sb.WriteString(`"`)
		case int, int32, int64, uint, uint32, uint64, float32, float64, bool:
			sb.WriteString(fmt.Sprintf("%v", val))
		default:
			sb.WriteString(`"`)
			sb.WriteString(escapeJSON(fmt.Sprintf("%v", val)))
			sb.WriteString(`"`)
		}
	}

	sb.WriteString("}")
	return sb.String()
}

// escapeJSON escapes special characters for JSON strings.
func escapeJSON(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	s = strings.ReplaceAll(s, "\r", `\r`)
	s = strings.ReplaceAll(s, "\t", `\t`)
	return s
}

// Debug logs a debug message.
func (l *Logger) Debug(msg string, args ...interface{}) {
	l.log(LevelDebug, msg, args...)
}

// Info logs an info message.
func (l *Logger) Info(msg string, args ...interface{}) {
	l.log(LevelInfo, msg, args...)
}

// Warn logs a warning message.
func (l *Logger) Warn(msg string, args ...interface{}) {
	l.log(LevelWarn, msg, args...)
}

// Error logs an error message.
func (l *Logger) Error(msg string, args ...interface{}) {
	l.log(LevelError, msg, args...)
}

// Fatal logs a fatal message and exits the program.
func (l *Logger) Fatal(msg string, args ...interface{}) {
	l.log(LevelFatal, msg, args...)
}

// Close closes the logger and any open files.
func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file != nil {
		err := l.file.Close()
		l.file = nil
		return err
	}
	return nil
}

// Global package-level functions that use the default logger

// Debug logs a debug message using the default logger.
func Debug(msg string, args ...interface{}) {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	defaultLogger.log(LevelDebug, msg, args...)
}

// Info logs an info message using the default logger.
func Info(msg string, args ...interface{}) {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	defaultLogger.log(LevelInfo, msg, args...)
}

// Warn logs a warning message using the default logger.
func Warn(msg string, args ...interface{}) {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	defaultLogger.log(LevelWarn, msg, args...)
}

// Error logs an error message using the default logger.
func Error(msg string, args ...interface{}) {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	defaultLogger.log(LevelError, msg, args...)
}

// Fatal logs a fatal message and exits the program using the default logger.
func Fatal(msg string, args ...interface{}) {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	defaultLogger.log(LevelFatal, msg, args...)
}

// With returns a new logger with additional fields.
func With(key string, value interface{}) *Logger {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultLogger.With(key, value)
}

// WithComponent returns a new logger with a component name.
func WithComponent(component string) *Logger {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultLogger.WithComponent(component)
}

// Default returns the default logger instance.
func Default() *Logger {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultLogger
}

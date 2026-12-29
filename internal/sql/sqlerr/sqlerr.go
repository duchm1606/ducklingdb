// Package sqlerr defines the errors that SQL clients see. Each carries one of
// PostgreSQL's SQLSTATE codes, by which programs tell errors apart.
package sqlerr

import (
	"errors"
	"fmt"
)

// Code is a SQLSTATE.
type Code string

const (
	ProtocolViolation    Code = "08P01"
	NotSupported         Code = "0A000"
	StringTooLong        Code = "22001"
	OutOfRange           Code = "22003"
	DivisionByZero       Code = "22012"
	InvalidEncoding      Code = "22021"
	InvalidText          Code = "22P02"
	InvalidLimit         Code = "2201W"
	NotNullViolation     Code = "23502"
	UniqueViolation      Code = "23505"
	ActiveTransaction    Code = "25001"
	NoActiveTransaction  Code = "25P01"
	FailedTransaction    Code = "25P02"
	SerializationFailure Code = "40001"
	CompletionUnknown    Code = "40003"
	Syntax               Code = "42601"
	AmbiguousColumn      Code = "42702"
	UndefinedColumn      Code = "42703"
	DuplicateColumn      Code = "42701"
	DuplicateAlias       Code = "42712"
	Grouping             Code = "42803"
	DatatypeMismatch     Code = "42804"
	UndefinedFunction    Code = "42883"
	UndefinedTable       Code = "42P01"
	DuplicateTable       Code = "42P07"
	InvalidColumnRef     Code = "42P10"
	InvalidTableDef      Code = "42P16"
	StatementTooComplex  Code = "54001"
	QueryCanceled        Code = "57014"
	ShuttingDown         Code = "57P01"
	Internal             Code = "XX000"
)

type Error struct {
	Code    Code
	Message string
}

func (e *Error) Error() string { return e.Message }

func New(code Code, format string, args ...any) error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// CodeOf returns the code of err, or "" if it has none.
func CodeOf(err error) Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// Unsupported says that a valid statement asks for something DucklingDB cannot do.
// It must be used for everything that would otherwise be ignored.
func Unsupported(format string, args ...any) error {
	return New(NotSupported, "%s is not supported", fmt.Sprintf(format, args...))
}

// Package validator validates incoming request DTOs against struct tags
// (go-playground/validator), turning the first failure or set of
// failures into a single apperror.Error with a field->reason map, instead
// of every handler hand-rolling its own "is this field set" checks.
package validator

import (
	"strings"

	"github.com/go-playground/validator/v10"

	"Library-Management-Backend/internal/apperror"
)

var v = validator.New(validator.WithRequiredStructEnabled())

// Struct validates s against its `validate:"..."` tags and returns a
// ready-to-respond-with *apperror.Error (CodeValidation) if anything
// fails, or nil if s is valid.
func Struct(s any) error {
	err := v.Struct(s)
	if err == nil {
		return nil
	}

	fieldErrs, ok := err.(validator.ValidationErrors)
	if !ok {
		// Struct-level (not field-level) error — a programming mistake
		// (e.g. validating a non-struct), not a client input problem.
		return apperror.Internal(err)
	}

	fields := make(map[string]string, len(fieldErrs))
	for _, fe := range fieldErrs {
		fields[jsonFieldName(fe)] = describe(fe)
	}
	return apperror.Validation("request validation failed", fields)
}

// jsonFieldName lowercases the Go field name as a fallback; validator's
// Field() already reports the struct field name, and most of our DTOs
// use JSON tags that are just the lowerCamel form of that name, so this
// keeps the field-error map's keys matching what the client actually
// sent without wiring up a second reflection pass just for JSON tags.
func jsonFieldName(fe validator.FieldError) string {
	name := fe.Field()
	if name == "" {
		return name
	}
	return strings.ToLower(name[:1]) + name[1:]
}

func describe(fe validator.FieldError) string {
	switch fe.Tag() {
	case "required":
		return "is required"
	case "min":
		return "must be at least " + fe.Param()
	case "max":
		return "must be at most " + fe.Param()
	case "email":
		return "must be a valid email address"
	default:
		return "is invalid (" + fe.Tag() + ")"
	}
}

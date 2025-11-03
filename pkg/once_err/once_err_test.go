package once_err

import (
	"errors"
	"testing"
)

func TestNewOnceErr_Nil(t *testing.T) {
	oe := OnceErr{}
	err := oe.Do(func() error {
		return nil
	}).Err()
	if err != nil {
		t.Log(err.Error())
	}
}

func TestNewOnceErr_Err(t *testing.T) {
	oe := OnceErr{}
	err := oe.Do(func() error {
		return errors.New("test error")
	}).Err()
	if err != nil {
		t.Log(err.Error())
	}
}

package once_err

import "sync"

type OnceErr struct {
	once sync.Once
	err  error
}

func (o *OnceErr) Do(f func() error) *OnceErr {
	o.once.Do(func() {
		o.err = f()
	})

	return o
}

func (o *OnceErr) Err() error {
	return o.err
}

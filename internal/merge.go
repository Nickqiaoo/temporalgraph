package internal

import (
	"fmt"
	"reflect"
	"github.com/Nickqiaoo/temporalgraph/internal/generic"
)

func RegisterValuesMergeFunc[T any](fn func([]T) (T, error)) {
	mergeFuncs[generic.TypeOf[T]()] = fn
}

var mergeFuncs = map[reflect.Type]any{}

func GetMergeFunc(typ reflect.Type) func([]any) (any, error) {
	if fn, ok := mergeFuncs[typ]; ok {
		return func(vs []any) (any, error) {
			rvs := reflect.MakeSlice(reflect.SliceOf(typ), 0, len(vs))
			for _, v := range vs {
				if t := reflect.TypeOf(v); t != typ {
					return nil, fmt.Errorf(
						"(values merge) field type mismatch. expected: '%v', got: '%v'", typ, t)
				}
				rvs = reflect.Append(rvs, reflect.ValueOf(v))
			}

			rets := reflect.ValueOf(fn).Call([]reflect.Value{rvs})
			var err error
			if !rets[1].IsNil() {
				err = rets[1].Interface().(error)
			}
			return rets[0].Interface(), err
		}
	}

	if typ.Kind() == reflect.Map {
		return func(vs []any) (any, error) {
			return mergeMap(typ, vs)
		}
	}

	return nil
}

func mergeMap(typ reflect.Type, vs []any) (any, error) {
	merged := reflect.MakeMap(typ)
	for _, v := range vs {
		if t := reflect.TypeOf(v); t != typ {
			return nil, fmt.Errorf(
				"(values merge map) field type mismatch. expected: '%v', got: '%v'", typ, t)
		}

		iter := reflect.ValueOf(v).MapRange()
		for iter.Next() {
			key, val := iter.Key(), iter.Value()
			if merged.MapIndex(key).IsValid() {
				return nil, fmt.Errorf("(values merge map) duplicated key ('%v') found", key.Interface())
			}
			merged.SetMapIndex(key, val)
		}
	}

	return merged.Interface(), nil
}

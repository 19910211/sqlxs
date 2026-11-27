package sqlxs

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/19910211/easyjson/buffer"
)

var errUnbalancedEscape = errors.New("no char after escape char")

func escape(b *buffer.Buffer, input string) {
	var start = 0
	for i, ch := range input {
		var replacement string
		switch ch {
		case '\x00':
			replacement = `\x00`
		case '\r':
			replacement = `\r`
		case '\n':
			replacement = `\n`
		case '\\':
			replacement = `\\`
		case '\'':
			replacement = `\'`
		case '"':
			replacement = `\"`
		case '\x1a':
			replacement = `\x1a`
		default:
			continue // 普通字符，继续循环
		}

		// 先写入之前的普通字符
		if start < i {
			b.AppendString(input[start:i])
		}
		// 写入转义序列
		b.AppendString(replacement)
		start = i + 1
	}

	// 写入剩余普通字符
	if start < len(input) {
		b.AppendString(input[start:])
	}
}

func format(query string, args ...any) (BodyBuffer, error) {
	var err error
	defer func() {
		if err != nil {
			err = newAcceptableError(err)
		}
	}()

	numArgs := len(args)
	if numArgs == 0 {
		return nil, nil
	}

	var (
		b        buffer.Buffer
		argIndex int
		bytes    = len(query)
	)
	for i := 0; i < bytes; i++ {
		ch := query[i]
		switch ch {
		case '?':
			if argIndex >= numArgs {
				return nil, fmt.Errorf("%d ? in sql, but only %d arguments provided",
					argIndex+1, numArgs)
			}

			writeValue(&b, args[argIndex])
			argIndex++
		case ':', '$':
			var j int
			for j = i + 1; j < bytes; j++ {
				char := query[j]
				if char < '0' || '9' < char {
					break
				}
			}

			if j > i+1 {
				index, err := strconv.Atoi(query[i+1 : j])
				if err != nil {
					return nil, err
				}

				// index starts from 1 for pg or oracle
				if index > argIndex {
					argIndex = index
				}

				index--
				if index < 0 || numArgs <= index {
					return nil, fmt.Errorf("wrong index %d in sql", index)
				}

				writeValue(&b, args[index])
				i = j - 1
			}
		case '\'', '"', '`':
			b.AppendByte(ch)

			for j := i + 1; j < bytes; j++ {
				cur := query[j]
				b.AppendByte(cur)

				if cur == '\\' {
					j++
					if j >= bytes {
						return nil, errUnbalancedEscape
					}

					b.AppendByte(query[j])
				} else if cur == ch {
					i = j
					break
				}
			}
		default:
			b.AppendByte(ch)
		}
	}

	if argIndex < numArgs {
		return nil, fmt.Errorf("%d arguments provided, not matching sql", argIndex)
	}

	if b.BufsSize() > 0 {
		return b.BuildBytes(GetBuf(b.Size())), nil
	}

	return b.BuildBytes(), nil
}

func writeValue(buf *buffer.Buffer, arg any) {
	switch v := arg.(type) {
	case bool:
		if v {
			buf.AppendByte('1')
		} else {
			buf.AppendByte('0')
		}
	case string:
		buf.AppendByte('\'')
		escape(buf, v)
		buf.AppendByte('\'')
	case time.Time:
		buf.AppendByte('\'')
		buf.AppendString(v.String())
		buf.AppendByte('\'')
	case *time.Time:
		buf.AppendByte('\'')
		buf.AppendString(v.String())
		buf.AppendByte('\'')
	case float32:
		var b [15]byte
		buf.AppendBytes(strconv.AppendFloat(b[:0], float64(v), 'f', -1, 32))
	case float64:
		var b [25]byte
		buf.AppendBytes(strconv.AppendFloat(b[:0], v, 'f', -1, 64))
	case int:
		var b [20]byte
		buf.AppendBytes(strconv.AppendInt(b[:0], int64(v), 10))
	case int8:
		var b [3]byte
		buf.AppendBytes(strconv.AppendInt(b[:0], int64(v), 10))
	case int16:
		var b [5]byte
		buf.AppendBytes(strconv.AppendInt(b[:0], int64(v), 10))
	case int32:
		var b [10]byte
		buf.AppendBytes(strconv.AppendInt(b[:0], int64(v), 10))
	case int64:
		var b [20]byte
		buf.AppendBytes(strconv.AppendInt(b[:0], v, 10))
	case uint:
		var b [20]byte
		buf.AppendBytes(strconv.AppendUint(b[:0], uint64(v), 10))
	case uint8:
		var b [3]byte
		buf.AppendBytes(strconv.AppendUint(b[:0], uint64(v), 10))
	case uint16:
		var b [5]byte
		buf.AppendBytes(strconv.AppendUint(b[:0], uint64(v), 10))
	case uint32:
		var b [10]byte
		buf.AppendBytes(strconv.AppendUint(b[:0], uint64(v), 10))
	case uint64:
		var b [20]byte
		buf.AppendBytes(strconv.AppendUint(b[:0], v, 10))
	default:
		buf.AppendString(fmt.Sprint(v))
	}
}

type acceptableError struct {
	err error
}

func newAcceptableError(err error) error {
	return acceptableError{
		err: err,
	}
}

func (e acceptableError) Error() string {
	return e.err.Error()
}

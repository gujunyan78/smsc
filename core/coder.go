package core

import (
	"encoding/binary"
	"fmt"
	"unicode/utf16"
)

const (
	GSM7BitEncoding  byte = 0x00 // GSM 7-bit default alphabet
	ASCIIEncoding    byte = 0x01 // ASCII
	Latin1Encoding   byte = 0x03 // ISO-8859-1 (Latin1)
	UCS2Encoding     byte = 0x08 // UCS2 (UTF-16BE)
	CyrillicEncoding byte = 0x06 // ISO-8859-5 (Cyrillic)
	HebrewEncoding   byte = 0x07 // ISO-8859-8 (Hebrew)
)

// GSM 7-bit字符集映射表
var gsm7BitChars = []rune{
	'@', '£', '$', '¥', 'è', 'é', 'ù', 'ì', 'ò', 'Ç', '\n', 'Ø', 'ø', '\r', 'Å', 'å',
	'Δ', '_', 'Φ', 'Γ', 'Λ', 'Ω', 'Π', 'Ψ', 'Σ', 'Θ', 'Ξ', ' ', 'Æ', 'æ', 'ß', 'É',
	' ', '!', '"', '#', '¤', '%', '&', '\'', '(', ')', '*', '+', ',', '-', '.', '/',
	'0', '1', '2', '3', '4', '5', '6', '7', '8', '9', ':', ';', '<', '=', '>', '?',
	'¡', 'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M', 'N', 'O',
	'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z', 'Ä', 'Ö', 'Ñ', 'Ü', '§',
	'¿', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o',
	'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z', 'ä', 'ö', 'ñ', 'ü', 'à',
}

// GSM 7-bit扩展字符集映射表
var gsm7BitExtChars = map[byte]rune{
	0x0A: '\f', 0x14: '^', 0x28: '{', 0x29: '}', 0x2F: '\\',
	0x3C: '[', 0x3D: '~', 0x3E: ']', 0x40: '|', 0x65: '€',
}

// decodeGSM7Bit 解码GSM 7-bit编码
func DecodeGSM7Bit(data []byte) ([]byte, error) {
	var result []rune
	septets := make([]byte, len(data))
	copy(septets, data)

	var shift = false
	for i := 0; i < len(septets); i++ {
		b := septets[i]

		if shift {
			// 处理扩展字符
			if char, ok := gsm7BitExtChars[b]; ok {
				result = append(result, char)
			} else {
				result = append(result, '?') // 无法识别的扩展字符
			}
			shift = false
		} else if b == 0x1B {
			// 转义字符，下一个字符是扩展字符
			shift = true
		} else {
			// 普通GSM字符
			if int(b) < len(gsm7BitChars) {
				result = append(result, gsm7BitChars[b])
			} else {
				result = append(result, '?') // 无法识别的字符
			}
		}
	}

	return []byte(string(result)), nil
}

// decodeUCS2 解码UCS2/UTF-16BE编码
func DecodeUCS2(data []byte) ([]byte, error) {
	if len(data)%2 != 0 {
		return nil, fmt.Errorf("invalid UCS2 data length: %d", len(data))
	}

	utf16Data := make([]uint16, len(data)/2)
	for i := 0; i < len(utf16Data); i++ {
		utf16Data[i] = binary.BigEndian.Uint16(data[i*2:])
	}

	runes := utf16.Decode(utf16Data)
	return []byte(string(runes)), nil
}

// encodeUCS2 编码为UCS2/UTF-16BE
func EncodeUCS2(text string) ([]byte, error) {
	runes := []rune(text)
	utf16Data := utf16.Encode(runes)

	data := make([]byte, len(utf16Data)*2)
	for i, v := range utf16Data {
		binary.BigEndian.PutUint16(data[i*2:], v)
	}

	return data, nil
}

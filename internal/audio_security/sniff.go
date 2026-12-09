package audio_security

import (
	"bytes"
	"encoding/binary"
)

// sniffSize — сколько байт читаем для проверки magic bytes.
// ffprobe ждёт больше, но 512 байт достаточно, чтобы отличить наши форматы.
const sniffSize = 512

// Разрешённые контейнеры (format_name у ffprobe может быть списком через
// запятую — сверяем по токенам) и кодеки.
var (
	allowedFormatNames = map[string]bool{
		"wav":    true,
		"flac":   true,
		"mp3":    true,
		"ogg":    true,
		"mp4":    true, // m4a — это mp4-контейнер
		"m4a":    true,
		"aac":    true, // сырой aac-поток (adts)
		"adts":   true,
		"mov":    true, // m4a-файлы из GarageBand/Logic начинаются с mov
	}

	allowedAudioCodecs = map[string]bool{
		"mp3":       true,
		"aac":       true,
		"flac":      true,
		"vorbis":    true,
		"opus":      true,
		"alac":      true,
		"pcm_s16le": true,
		"pcm_s24le": true,
		"pcm_s32le": true,
		"pcm_f32le": true,
		"pcm_s16be": true,
		"pcm_s24be": true,
	}

	// Под видом аудио иногда кладут плейлисты: ffmpeg по ним ходит по
	// URL'ам (в т.ч. на localhost) — классический SSRF. Запрещаем до
	// любых манипуляций с файлом.
	bannedFormatNames = map[string]bool{
		"hls":       true,
		"applehttp": true,
		"concat":    true,
		"m3u8":      true,
		"dash":      true,
		"segment":   true,
		"pipe":      true,
		"tcp":       true,
		"http":      true,
		"https":     true,
		"rtmp":      true,
	}
)

// sniff по первым байтам определяет ожидаемый формат. Возвращает false,
// если данные не похожи ни на один разрешённый аудиоформат — тогда до
// ffprobe дело не доходит.
func sniff(head []byte) bool {
	if len(head) < 12 {
		return false
	}

	switch {
	// WAV: RIFF....WAVE
	case bytes.Equal(head[:4], []byte("RIFF")) && bytes.Equal(head[8:12], []byte("WAVE")):
		return true
	// FLAC
	case bytes.Equal(head[:4], []byte("fLaC")):
		return true
	// OGG
	case bytes.Equal(head[:4], []byte("OggS")):
		return true
	// MP3: ID3v2-тег или фрейм-синхронайзер
	case bytes.Equal(head[:3], []byte("ID3")), head[0] == 0xff && head[1]&0xe0 == 0xe0:
		return true
	// MP4/M4A: поле size (big endian) + литеры "ftyp" на офсете 4.
	// Бренд на офсете 8 не проверяем — их десятки (M4A ,isom,mp42,MSNV...).
	case binary.BigEndian.Uint32(head[0:4]) >= 8 && bytes.Equal(head[4:8], []byte("ftyp")):
		return true
	// ADTS AAC-поток: синхронайзер 0xFFF(0-1) + layer == 0
	case head[0] == 0xff && head[1]&0xf6 == 0xf0:
		return true
	}

	return false
}

// formatAllowed проверяет, что format_name не в запрещённых и его токены
// внутри разрешённых.
func formatAllowed(formatName string) (bool, bool) {
	allowed, banned := true, false
	start := 0
	for i := 0; i <= len(formatName); i++ {
		if i != len(formatName) && formatName[i] != ',' {
			continue
		}
		token := formatName[start:i]
		start = i + 1
		if token == "" {
			continue
		}
		if bannedFormatNames[token] {
			banned = true
		}
		if !allowedFormatNames[token] {
			allowed = false
		}
	}
	return allowed, banned
}

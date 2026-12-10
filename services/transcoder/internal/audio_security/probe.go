package audio_security

import (
	"context"
	"encoding/json"
	"os/exec"
	"strconv"
	"time"
)

// ffprobeTimeout — предел на разбор одного файла. Повреждённый или
// зацикленный вход не должен держать горутину вечно.
const ffprobeTimeout = 10 * time.Second

// maxDuration — максимальная длительность загружаемого трека.
const maxDuration = 10 * time.Minute

// ffProbeOutput — то, что запрашиваем у ffprobe (-show_format -show_streams).
type ffProbeOutput struct {
	Streams []struct {
		CodecType   string `json:"codec_type"`
		CodecName   string `json:"codec_name"`
		Disposition struct {
			AttachedPic int `json:"attached_pic"`
		} `json:"disposition"`
	} `json:"streams"`
	Format struct {
		FormatName string `json:"format_name"`
		// duration ffprobe отдаёт строкой ("154.274000") — парсим сами.
		DurationStr string `json:"duration"`
	} `json:"format"`

	DurationFloat float64 // заполняется в probe() из Format.DurationStr
}

// probe запускает ffprobe по файлу и разбирает JSON. Аргументы передаются
// отдельными строками — никакого sh -c, спецсимволы в имени файла безопасны
// (имя вообще генерируем сами через uuid).
func probe(ctx context.Context, path string) (*ffProbeOutput, *ValidationError) {
	ctx, cancel := context.WithTimeout(ctx, ffprobeTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "ffprobe",
		"-v", "quiet",
		"-threads", "1",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		// имя файла генерируем сами (uuid), так что даже начало с "-" исключено
		path,
	)
	out, err := cmd.Output()
	if err != nil {
		// Неразбираемый файл ffprobe завершает с ненулевым кодом — это отказ
		// валидации, а не внутренняя ошибка. Таймаут контекста тоже сюда падает.
		if ctx.Err() != nil {
			return nil, fail(CodeProbeFailed, "ffprobe timeout")
		}
		return nil, fail(CodeProbeFailed, "ffprobe could not parse file")
	}

	var res ffProbeOutput
	if err := json.Unmarshal(out, &res); err != nil {
		return nil, fail(CodeInternal, "parse ffprobe output: %v", err)
	}
	dur, err := strconv.ParseFloat(res.Format.DurationStr, 64)
	if err != nil {
		return nil, fail(CodeProbeFailed, "ffprobe returned no duration")
	}
	res.DurationFloat = dur
	if res.DurationFloat == 0 && len(res.Streams) == 0 {
		return nil, fail(CodeProbeFailed, "ffprobe returned no streams")
	}
	return &res, nil
}

// validateProbe применяет правила к результату ffprobe.
func validateProbe(res *ffProbeOutput) *ValidationError {
	if allowed, banned := formatAllowed(res.Format.FormatName); banned {
		return fail(CodePlaylist, "playlist/probe format %q is forbidden", res.Format.FormatName)
	} else if !allowed {
		return fail(CodeNotAllowed, "container %q is not allowed", res.Format.FormatName)
	}

	hasAudio := false
	for _, s := range res.Streams {
		switch s.CodecType {
		case "audio":
			if !allowedAudioCodecs[s.CodecName] {
				return fail(CodeNotAllowed, "audio codec %q is not allowed", s.CodecName)
			}
			hasAudio = true
		case "video":
			// Вшитые обложки альбомов — ок, полноценная видеодорожка — нет.
			if s.Disposition.AttachedPic != 1 {
				return fail(CodeNoAudio, "video stream detected (codec %q)", s.CodecName)
			}
		}
	}
	if !hasAudio {
		return fail(CodeNoAudio, "no audio stream in file")
	}

	if res.DurationFloat <= 0 {
		return fail(CodeProbeFailed, "missing or invalid duration")
	}
	if d := time.Duration(res.DurationFloat * float64(time.Second)); d > maxDuration {
		return fail(CodeTooLong, "duration %s exceeds limit %s", d, maxDuration)
	}
	return nil
}

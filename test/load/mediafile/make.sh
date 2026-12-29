#!/bin/sh
# Makes the files in originals/ again. All of it is computed here: nothing is taken
# from anybody. It needs ffmpeg with x264 and Opus, and cwebp. Another version of
# them makes other bytes, so originals/ is in the repository.
set -eu
cd "$(dirname "$0")"
out=originals
work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
mkdir -p "$out"

ff() { ffmpeg -hide_banner -loglevel error -y -fflags +bitexact "$@"; }

# still <width>x<height> <second> <file>: a picture with fine and with smooth parts.
still() {
	ff -f lavfi -i "mandelbrot=size=$1:rate=1:start_scale=0.6:end_scale=0.02:end_pts=40" \
		-f lavfi -i "gradients=size=$1:rate=1:seed=$2:nb_colors=3:c0=0xF2C14E:c1=0x2E6F95:c2=0x7A3B69:x0=100:y0=80:x1=700:y1=500" \
		-filter_complex "[0][1]blend=all_mode=screen:all_opacity=0.7,trim=start=$2,setpts=PTS-STARTPTS" -frames:v 1 "$3"
}

# preview <file> <name>: the tiny JPEG that is inside a message, 40 pixels as in the app.
preview() {
	ff -i "$1" -vf "scale=40:40:force_original_aspect_ratio=decrease" -frames:v 1 -c:v mjpeg -q:v 8 -flags +bitexact "$out/$2.preview.jpg"
}

still 800x600 5 "$work/a.png"
still 1280x960 12 "$work/b.png"
still 1536x2048 20 "$work/c.png"
ff -i "$work/a.png" -pix_fmt yuvj420p -q:v 12 "$out/photo-1.jpg"
ff -i "$work/b.png" -pix_fmt yuvj420p -q:v 6 "$out/photo-2.jpg"
ff -i "$work/c.png" -pix_fmt yuvj420p -q:v 9 "$out/photo-3.jpg"
cwebp -quiet -q 40 "$work/a.png" -o "$out/picture-1.webp"
cwebp -quiet -q 60 "$work/b.png" -o "$out/picture-2.webp"
preview "$work/a.png" a
preview "$work/b.png" b
preview "$work/c.png" c

# Screenshots: flat areas, sharp edges, few colours.
ff -f lavfi -i "testsrc=size=540x960:rate=1" -frames:v 1 -vf "trim=start=3" "$out/screen-1.png"
ff -f lavfi -i "gradients=size=720x1280:rate=1:seed=4:nb_colors=3:c0=0xF5F5F5:c1=0xC9D6DF:c2=0x9FB8AD:x0=0:y0=0:x1=700:y1=1200" -f lavfi -i "testsrc2=size=620x700:rate=1" \
	-filter_complex "[0][1]overlay=50:200" -frames:v 1 -pred mixed "$out/screen-2.png"
preview "$out/screen-1.png" screen-1
preview "$out/screen-2.png" screen-2

# Stickers: a face without a background.
face() {
	ff -f lavfi -i "color=black:size=$1x$1:rate=1,format=rgba" -frames:v 1 -vf "geq=\
r='if(lt(hypot(X-W*0.33,Y-H*0.4),W*0.07)+lt(hypot(X-W*0.67,Y-H*0.4),W*0.07)+between(hypot(X-W/2,Y-H*0.5),W*0.24,W*0.29)*gt(Y,H*0.58),40,$2)':\
g='if(lt(hypot(X-W*0.33,Y-H*0.4),W*0.07)+lt(hypot(X-W*0.67,Y-H*0.4),W*0.07)+between(hypot(X-W/2,Y-H*0.5),W*0.24,W*0.29)*gt(Y,H*0.58),30,$3)':\
b='if(lt(hypot(X-W*0.33,Y-H*0.4),W*0.07)+lt(hypot(X-W*0.67,Y-H*0.4),W*0.07)+between(hypot(X-W/2,Y-H*0.5),W*0.24,W*0.29)*gt(Y,H*0.58),30,60+60*Y/H)':\
a='if(lt(hypot(X-W/2,Y-H/2),W*0.46),255,0)'" "$work/face-$1.png"
	cwebp -quiet -q "$4" -alpha_q 60 "$work/face-$1.png" -o "$5"
}
face 256 250 200 40 "$out/sticker-1.webp"
face 512 120 210 90 "$out/sticker-2.webp"

# Moving pictures.
ff -f lavfi -i "testsrc=size=160x120:rate=8:duration=1.5" -filter_complex "split[a][b];[a]palettegen=max_colors=32[p];[b][p]paletteuse=dither=none" "$out/moving-1.gif"
ff -f lavfi -i "gradients=size=200x200:rate=8:duration=2:seed=9:nb_colors=2:c0=0xF76C5E:c1=0x3D348B:speed=0.05:x0=0:y0=0:x1=150:y1=150" -filter_complex "format=rgb24,split[a][b];[a]palettegen=max_colors=48[p];[b][p]paletteuse=dither=none" "$out/moving-2.gif"

# clip <picture source> <seconds> <rate factor> <file>
clip() {
	ff -f lavfi -i "$1" -f lavfi -i "aevalsrc='0.2*sin(2*PI*220*t)*(1+sin(2*PI*2*t))/2+0.1*sin(2*PI*330*t)':sample_rate=48000" -t "$2" \
		-c:v libx264 -profile:v main -pix_fmt yuv420p -crf "$3" -g 48 -threads 1 -c:a aac -b:a 64k -ac 1 \
		-flags:v +bitexact -flags:a +bitexact -movflags +faststart "$4"
}
clip "testsrc2=size=480x270:rate=24" 4 30 "$out/clip-1.mp4"
clip "mandelbrot=size=360x640:rate=24:start_scale=1.5:end_scale=0.05:end_pts=240" 7 36 "$out/clip-2.mp4"
ff -i "$out/clip-1.mp4" -frames:v 1 "$work/clip-1.png"
ff -i "$out/clip-2.mp4" -frames:v 1 "$work/clip-2.png"
preview "$work/clip-1.png" clip-1
preview "$work/clip-2.png" clip-2

# A voice: a tone with harmonics in syllables and pauses.
ff -f lavfi -i "aevalsrc='(0.3*sin(2*PI*(130+20*sin(2*PI*0.7*t))*t)+0.2*sin(4*PI*130*t)+0.12*sin(6*PI*130*t)+0.05*sin(14*PI*130*t))*pow(abs(sin(2*PI*1.9*t)),0.6)*gt(sin(2*PI*0.23*t)+0.8,0)':sample_rate=48000" \
	-t 20 -c:a libopus -b:a 28k -vbr off -ac 1 -application voip -frame_duration 20 -fflags +bitexact "$out/voice.opus"

du -k "$out"

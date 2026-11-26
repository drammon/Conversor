#!/usr/bin/env bash
# Gera arquivos de teste em ./samples (requer ffmpeg instalado na máquina)
set -e
mkdir -p samples
ffmpeg -y -loglevel error -f lavfi -i testsrc=size=1280x720:rate=30 -f lavfi -i sine=frequency=440 \
  -t "${1:-20}" -c:v libx264 -pix_fmt yuv420p -c:a aac samples/video.mp4
ffmpeg -y -loglevel error -f lavfi -i sine=frequency=440 -t 30 samples/audio.wav
ffmpeg -y -loglevel error -f lavfi -i testsrc=size=1920x1080 -frames:v 1 samples/imagem.png
ls -lh samples

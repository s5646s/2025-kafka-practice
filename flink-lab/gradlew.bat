@echo off
if exist gradle (
  gradle %*
) else (
  echo Gradle is required but not installed
  exit /b 1
)

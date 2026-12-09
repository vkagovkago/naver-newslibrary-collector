@echo off
chcp 65001 >nul
echo Building NaverNewsLibraryCollector.exe ...
python -m PyInstaller --noconfirm --clean --onefile --windowed ^
  --name NaverNewsLibraryCollector ^
  --exclude-module pandas ^
  --exclude-module pyarrow ^
  --exclude-module numpy ^
  --exclude-module numba ^
  --exclude-module llvmlite ^
  --exclude-module playwright ^
  --exclude-module matplotlib ^
  --exclude-module scipy ^
  --exclude-module torch ^
  --exclude-module PIL ^
  --exclude-module IPython ^
  --exclude-module jupyter ^
  --exclude-module pytest ^
  gui_app.py
if %ERRORLEVEL% NEQ 0 (
    echo Build failed!
    exit /b %ERRORLEVEL%
)
echo.
echo Build succeeded: dist\NaverNewsLibraryCollector.exe

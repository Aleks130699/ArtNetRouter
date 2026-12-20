@echo off
REM Builds ArtNetRouter.exe (single file, no console window, tray icon).
REM Needs Python 3.11+ installed. Run by double-clicking this file.
cd /d "%~dp0"
where py >nul 2>nul && (set PY=py) || (set PY=python)
%PY% -m pip install --upgrade pyinstaller pystray pillow
if errorlevel 1 goto fail
%PY% -m PyInstaller --noconfirm --clean --onefile --noconsole --name ArtNetRouter --icon artnet_router.ico --add-data "artnet_router.ico;." --hidden-import pystray._win32 artnet_router.py
if errorlevel 1 goto fail
copy /y dist\ArtNetRouter.exe . >nul
echo.
echo Done: ArtNetRouter.exe is in this folder.
pause
exit /b 0
:fail
echo.
echo Build failed - see the messages above.
pause
exit /b 1

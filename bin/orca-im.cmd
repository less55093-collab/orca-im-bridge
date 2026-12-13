@echo off
setlocal DisableDelayedExpansion
if not defined ORCA_IM_VENV set "ORCA_IM_VENV=%~dp0..\.venv"
"%ORCA_IM_VENV%\Scripts\python.exe" -I -B -m orca_im_bridge %*

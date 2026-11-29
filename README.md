# Smart Door V1

The initial starting repository is:

[testingElectroBAI/smart-door](https://github.com/testingElectroBAI/smart-door)

## Improvements in V1

- Polished user interface.
- Improved recording workflow.
- Improved dashboard behavior and supporting functionality.

## Problems V1 solves

- Increases the recording time limit beyond 10 minutes.
- Adds optional external USB storage for additional recording capacity.
- Makes recordings easier to manage.

## Features

- UI toggle for selecting the recording storage path.
- Extended recording time limit.
- Recording playback, download, locking, renaming, and deletion.
- Night vision.
- Board-temperature status.
- Optional USB storage for recordings.

## USB Drive Setup

Smart Door can use a USB drive for additional recording storage. The USB drive
must be mounted and contain a folder named `fallback_recordings`.

### 1. Automatic setup

The application automatically searches mounted drives under:

- `/mnt`
- `/media`
- `/run/media`

Create the required folder at the root of the USB drive:

```bash
mkdir -p /path/to/usb/fallback_recordings

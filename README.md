# Smart Door V1

The initial starting repository is:

[testingElectroBAI/smart-door](https://github.com/testingElectroBAI/smart-door)

## Improvements in V1

- Polished user interface.
- Improved recording workflow.
- Improved dashboard behavior and supporting functionality.

## Problems V1 solves

- Recording time cap increased from 10 minutes.
- Adding the optional ability to connect external USB storage and use a USB drive for extra storage for recordings.
- Makes recordings easier to manage.

## Features

- Toggle in the UI for selecting storage path.
- Extend Recording time limit.
- Recording playback, download, locking, renaming, and deletion.
- "Night vision"
- Board-temperature status.

## USB Drive Setup

### 1. Mount the USB drive

Mount the drive on the board:

```bash
sudo mkdir -p /mnt/ssd
sudo mount /dev/sda1 /mnt/ssd

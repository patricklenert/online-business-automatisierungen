#!/bin/bash
# shellcheck shell=bash

# Parameters
urls="$1"  # Single URL or comma-separated URLs
output_format="${2:-simple}"  # simple, json, or detailed
threads="${3:-50}"  # number of threads (default 50)

# Create temporary file for URL list if multiple URLs provided
if [[ "$urls" == *","* ]]; then
    # Multiple URLs - create temp file
    url_file=$(mktemp)
    echo "$urls" | tr ',' '\n' > "$url_file"
    
    case "$output_format" in
        "json")
            httpx -l "$url_file" -td -json -t "$threads"
            ;;
        "detailed")
            httpx -l "$url_file" -td -title -server -sc -cl -rt -t "$threads"
            ;;
        *)
            httpx -l "$url_file" -td -t "$threads"
            ;;
    esac
    
    # Cleanup
    rm -f "$url_file"
else
    # Single URL
    case "$output_format" in
        "json")
            httpx -u "$urls" -td -json
            ;;
        "detailed")
            httpx -u "$urls" -td -title -server -sc -cl -rt
            ;;
        *)
            httpx -u "$urls" -td
            ;;
    esac
fi
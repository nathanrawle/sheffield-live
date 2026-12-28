package ingest

import (
	"image"
	_ "image/jpeg"
	"os"
	"testing"
)

func TestPigoFacePriorDetectsFaceInPhoto(t *testing.T) {
	file, err := os.Open("testdata/kaia-kater-face-prior.jpg")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	img, _, err := image.Decode(file)
	if err != nil {
		t.Fatal(err)
	}
	detector, err := newPigoFacePriorDetector()
	if err != nil {
		t.Fatal(err)
	}
	sample := sampleImageFocus(img)
	detections, err := detector.Detect(sample)
	if err != nil {
		t.Fatal(err)
	}
	filtered := filterFacePriorDetections(detections, sample.width, sample.height)
	const wantRow, wantCol, tolerance = 26, 32, 4
	for _, face := range filtered {
		if face.Row >= wantRow-tolerance && face.Row <= wantRow+tolerance &&
			face.Col >= wantCol-tolerance && face.Col <= wantCol+tolerance {
			return
		}
	}
	t.Fatalf("want face within %d pixels of row %d, column %d in %dx%d sample, got %+v",
		tolerance, wantRow, wantCol, sample.width, sample.height, filtered)
}

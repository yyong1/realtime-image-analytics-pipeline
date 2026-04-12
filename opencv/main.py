import cv2
import numpy as np
import os
import json
import sys
from pathlib import Path
from sklearn.cluster import KMeans
import urllib.request

# YOLOv4-tiny model URLs and local file paths — always relative to opencv/ directory
_DIR = Path(__file__).resolve().parent
CFG_URL = "https://raw.githubusercontent.com/AlexeyAB/darknet/master/cfg/yolov4-tiny.cfg"
WEIGHTS_URL = "https://github.com/AlexeyAB/darknet/releases/download/darknet_yolo_v4_pre/yolov4-tiny.weights"
CFG_PATH = str(_DIR / "yolov4-tiny.cfg")
WEIGHTS_PATH = str(_DIR / "yolov4-tiny.weights")


# Download file if it doesn't exist
def download_file(url, destination):
    if not os.path.exists(destination):
        print(f"Downloading {destination}...")
        urllib.request.urlretrieve(url, destination)
        print("Download complete.")


download_file(CFG_URL, CFG_PATH)
download_file(WEIGHTS_URL, WEIGHTS_PATH)

# Load YOLOv4-tiny network using OpenCV DNN module
net = cv2.dnn.readNetFromDarknet(CFG_PATH, WEIGHTS_PATH)
net.setPreferableBackend(cv2.dnn.DNN_BACKEND_DEFAULT)
net.setPreferableTarget(cv2.dnn.DNN_TARGET_CPU)

# COCO class labels for YOLO (80 classes)
COCO_NAMES = [
    "person", "bicycle", "car", "motorbike", "aeroplane", "bus",
    "train", "truck", "boat", "traffic light", "fire hydrant", "stop sign",
    "parking meter", "bench", "bird", "cat", "dog", "horse", "sheep",
    "cow", "elephant", "bear", "zebra", "giraffe", "backpack", "umbrella",
    "handbag", "tie", "suitcase", "frisbee", "skis", "snowboard", "sports ball",
    "kite", "baseball bat", "baseball glove", "skateboard", "surfboard",
    "tennis racket", "bottle", "wine glass", "cup", "fork", "knife", "spoon",
    "bowl", "banana", "apple", "sandwich", "orange", "broccoli", "carrot",
    "hot dog", "pizza", "donut", "cake", "chair", "sofa", "pottedplant", "bed",
    "diningtable", "toilet", "tvmonitor", "laptop", "mouse", "remote", "keyboard",
    "cell phone", "microwave", "oven", "toaster", "sink", "refrigerator", "book",
    "clock", "vase", "scissors", "teddy bear", "hair drier", "toothbrush"
]


def detect_objects(image, conf_threshold=0.3, nms_threshold=0.4):
    height, width = image.shape[:2]
    # Create blob from image
    blob = cv2.dnn.blobFromImage(image, 1 / 255.0, (416, 416), swapRB=True, crop=False)
    net.setInput(blob)

    # Get the names of the output layers
    ln = net.getUnconnectedOutLayersNames()
    layerOutputs = net.forward(ln)

    boxes = []
    confidences = []
    classIDs = []

    # Loop over each output layer
    for output in layerOutputs:
        for detection in output:
            scores = detection[5:]
            classID = np.argmax(scores)
            confidence = scores[classID]
            if confidence > conf_threshold:
                # YOLO returns center_x, center_y, width, height (relative)
                box = detection[0:4] * np.array([width, height, width, height])
                (centerX, centerY, w, h) = box.astype("int")
                x = int(centerX - (w / 2))
                y = int(centerY - (h / 2))
                boxes.append([x, y, int(w), int(h)])
                confidences.append(float(confidence))
                classIDs.append(classID)

    # Apply non-maxima suppression to suppress weak overlapping detections
    idxs = cv2.dnn.NMSBoxes(boxes, confidences, conf_threshold, nms_threshold)

    objects = []
    if len(idxs) > 0:
        for i in idxs.flatten():
            objects.append({
                "label": COCO_NAMES[classIDs[i]],
                "confidence": confidences[i],
                "box": boxes[i]
            })
    return objects


def get_dominant_colors(image, k=3):
    # Reshape image to list of pixels and convert to float
    pixels = image.reshape((-1, 3)).astype(np.float32)
    # Use KMeans clustering to find dominant colors
    kmeans = KMeans(n_clusters=k, random_state=42)
    kmeans.fit(pixels)
    colors = kmeans.cluster_centers_.astype(int).tolist()
    return colors


def extract_metadata(image_path):
    # Load image
    image = cv2.imread(image_path)
    if image is None:
        raise ValueError(f"Image not found or unable to load: {image_path}")

    height, width = image.shape[:2]

    # Detect objects using YOLOv4-tiny
    detected_objects = detect_objects(image)

    # Extract dominant colors
    dominant_colors = get_dominant_colors(image, k=3)

    metadata = {
        "image_path": image_path,
        "dimensions": {"width": width, "height": height},
        "recognized_objects": detected_objects,
        "dominant_colors": dominant_colors
    }
    return metadata


def publish_metadata(metadata, output_file="metadata.json"):
    # For demonstration, we write the metadata to a JSON file.
    with open(output_file, "w") as f:
        json.dump(metadata, f, indent=4)
    print(f"Metadata written to {output_file}")


if __name__ == "__main__":
    # Prefer a CLI argument or IMAGE_PATH env var so the script is easier to reuse.
    IMAGE_PATH = sys.argv[1] if len(sys.argv) > 1 else os.getenv("IMAGE_PATH", "")

    if not os.path.exists(IMAGE_PATH):
        print(f"Input image '{IMAGE_PATH}' not found. Please provide an image file.")
        exit(1)

    metadata = extract_metadata(IMAGE_PATH)
    publish_metadata(metadata)
    print(json.dumps(metadata, indent=4))

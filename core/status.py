"""Document status machine."""
from enum import StrEnum


class DocStatus(StrEnum):
    UPLOADING = "UPLOADING"
    UPLOAD_FAILED = "UPLOAD_FAILED"
    OCR_IN_PROGRESS = "OCR_IN_PROGRESS"
    OCR_FAILED = "OCR_FAILED"
    OCR_COMPLETED = "OCR_COMPLETED"
    INDEXING_IN_PROGRESS = "INDEXING_IN_PROGRESS"
    INDEXING_FAILED = "INDEXING_FAILED"
    INDEXING_COMPLETED = "INDEXING_COMPLETED"
    SUMMARIZING = "SUMMARIZING"
    SUMMARY_FAILED = "SUMMARY_FAILED"
    COMPLETED = "COMPLETED"


S = DocStatus

# Allowed transitions. Status changes are written as compare-and-set
TRANSITIONS: dict[DocStatus, set[DocStatus]] = {
    S.UPLOADING: {S.OCR_IN_PROGRESS, S.UPLOAD_FAILED},
    S.OCR_IN_PROGRESS: {S.OCR_COMPLETED, S.OCR_FAILED},
    S.OCR_COMPLETED: {S.INDEXING_IN_PROGRESS},
    S.INDEXING_IN_PROGRESS: {S.INDEXING_COMPLETED, S.INDEXING_FAILED},
    S.INDEXING_COMPLETED: {S.SUMMARIZING},
    S.SUMMARIZING: {S.COMPLETED, S.SUMMARY_FAILED},
    # Failed background stages can be retried; nothing leaves the upload/OCR failures.
    S.INDEXING_FAILED: {S.INDEXING_IN_PROGRESS},
    S.SUMMARY_FAILED: {S.SUMMARIZING},
    S.UPLOAD_FAILED: set(),
    S.OCR_FAILED: set(),
    S.COMPLETED: set(),
}


def can_transition(src: DocStatus, dst: DocStatus) -> bool:
    return dst in TRANSITIONS[src]

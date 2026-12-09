// Package sddl is Enter Space's own, minimal stand-in for github.com/cloudsoda/sddl.
//
// The real module is licensed LGPL-3.0, which a statically linked App Store binary
// cannot satisfy. go-smb2 imports it only for its optional ACL calls
// (Share.SecurityInfo, SetSecurityInfo and directory entries that carry a security
// descriptor); rclone's SMB backend uses none of them. This package keeps exactly the
// API go-smb2 compiles against and stores a descriptor as the raw bytes the server
// sent, so reading and writing files over SMB is unchanged. It does not parse or
// print SDDL strings.
//
// Original implementation, MIT licensed (see LICENSE). Wired in through the
// `replace github.com/cloudsoda/sddl` line in the fork's go.mod.
package sddl

import "errors"

// minHeader is the size of a self-relative security descriptor header (MS-DTYP 2.4.6).
const minHeader = 20

// SecurityDescriptor holds a Windows security descriptor in its binary form.
type SecurityDescriptor struct {
	raw []byte
}

// FromBinary wraps a binary security descriptor. It checks only the revision and
// the length of the header, then keeps a copy of the bytes.
func FromBinary(data []byte) (*SecurityDescriptor, error) {
	if len(data) < minHeader {
		return nil, errors.New("sddl: security descriptor is shorter than its header")
	}
	if data[0] != 1 {
		return nil, errors.New("sddl: unsupported security descriptor revision")
	}
	return &SecurityDescriptor{raw: append([]byte(nil), data...)}, nil
}

// Binary returns the descriptor exactly as FromBinary received it.
func (sd *SecurityDescriptor) Binary() []byte {
	if sd == nil {
		return nil
	}
	return append([]byte(nil), sd.raw...)
}

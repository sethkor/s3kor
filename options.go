package main

// copierOption sets an optional part of a BucketCopier, from cp's, mv's or sync's flags, before NewBucketCopier touches
// anything; an error stops it.
type copierOption func(*BucketCopier) error
